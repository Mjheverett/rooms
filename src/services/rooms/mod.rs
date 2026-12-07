use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use laravel::redis::{self, PendingScript, Subscription};
use laravel::str::{self, Ulid};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, oneshot};
use tokio::task::AbortHandle;
use tokio::time::{Instant, MissedTickBehavior};

use crate::config::rooms::RoomSettings;
use crate::support::guest::Guest;

macro_rules! script {
    ($file:literal) => {
        concat!(include_str!("rooms.lua"), include_str!($file))
    };
}

const PLACE: &str = script!("place.lua");
const LIFETIME_LEFT: &str = script!("lifetime_left.lua");
const CONNECT: &str = script!("connect.lua");
const LEAVE: &str = script!("leave.lua");
const CLOSE: &str = script!("close.lua");
const HEARTBEAT: &str = script!("heartbeat.lua");
const LOSE: &str = script!("lose.lua");
const SWEEP: &str = script!("sweep.lua");

/// Rooms and places live in Redis; each node keeps only its own sockets, timers and fan-out.
pub struct Rooms {
    capacity: usize,
    lifetime: Duration,
    heartbeat: Duration,
    redis: Arc<RoomKeys>,
    node: Arc<Mutex<Node>>,
}

struct RoomKeys {
    prefix: String,
    presence_ttl: Duration,
    grace_period: Duration,
}

#[derive(Default)]
struct Node {
    rooms: HashMap<Ulid, NodeRoom>,
    connections_by_guest: HashMap<Ulid, CurrentConnection>,
}

/// A Room this node has local Members in, so it listens to the Room's events and fans them out.
struct NodeRoom {
    frames: broadcast::Sender<ServerFrame>,
    connections: usize,
    listener: AbortHandle,
}

struct CurrentConnection {
    id: Ulid,
    room: Ulid,
    end: oneshot::Sender<EndReason>,
}

/// Why the server ended a connection that was still open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndReason {
    /// A newer connection, or a Join, took over the Member, so the client mustn't Reconnect.
    Replaced,
    /// The Member's presence ran out while the socket was open, so the client should Reconnect.
    Lost,
}

/// A Member's one live link to their Room. A newer connection, or Joining again, ends it.
pub struct Connection {
    id: Ulid,
    guest: Guest,
    pub room: Ulid,
    /// Who was present when this connection opened; `presence` frames on `received` follow on from it.
    pub present: Vec<PresentMember>,
    pub received: broadcast::Receiver<ServerFrame>,
    pub ended: oneshot::Receiver<EndReason>,
    node: Arc<Mutex<Node>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Message { from: Guest, body: String },
    Presence(Presence),
    RoomClosed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum Presence {
    Members {
        members: Vec<PresentMember>,
    },
    Joined {
        member: Guest,
    },
    Left {
        member: Guest,
    },
    /// The Member's connection was lost; they keep their place for the grace period.
    Reconnecting {
        member: Guest,
    },
    Reconnected {
        member: Guest,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresentMember {
    #[serde(flatten)]
    pub guest: Guest,
    pub reconnecting: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Message { body: String },
}

/// What travels between nodes on a Room's Pub/Sub channel. The Lua scripts publish `presence` and `ended`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RoomEvent {
    Message {
        from: Guest,
        body: String,
    },
    Presence(Presence),
    Ended {
        guest: Ulid,
        connection: Ulid,
        reason: EndReason,
    },
}

impl Rooms {
    pub fn new(settings: &RoomSettings) -> Self {
        Self {
            capacity: settings.capacity,
            lifetime: *settings.lifetime,
            heartbeat: *settings.heartbeat,
            redis: Arc::new(RoomKeys {
                prefix: settings.redis_prefix.clone(),
                presence_ttl: *settings.presence_ttl,
                grace_period: *settings.grace_period,
            }),
            node: Arc::default(),
        }
    }

    pub fn grace_period(&self) -> Duration {
        self.redis.grace_period
    }

    pub async fn place(&self, guest: &Guest) -> laravel::Result<Ulid> {
        let room: String = self
            .redis
            .script(PLACE)?
            .arg(guest.id.to_string())
            .arg(self.capacity)
            .arg(self.lifetime.as_millis() as u64)
            .arg(str::ulid().to_string())
            .await?;

        Ok(room.parse()?)
    }

    /// `None` when the Guest holds no place in the Room.
    pub async fn lifetime_left(&self, room: Ulid, guest: &Guest) -> laravel::Result<Option<Duration>> {
        let left: Option<u64> = self
            .redis
            .script(LIFETIME_LEFT)?
            .arg(guest.id.to_string())
            .arg(room.to_string())
            .await?;

        Ok(left.map(Duration::from_millis))
    }

    pub async fn connect(&self, room: Ulid, guest: &Guest) -> laravel::Result<Option<Connection>> {
        let Some(lifetime_left) = self.lifetime_left(room, guest).await? else {
            return Ok(None);
        };

        // Listen before taking the presence snapshot, so no change falls between it and the live updates.
        let attached = self.node.lock().unwrap().attach(room);
        let frames = match attached {
            Some(frames) => frames,
            None => self.listen(room, lifetime_left).await?,
        };
        let (end, ended) = oneshot::channel();
        let mut connection = Connection {
            id: str::ulid(),
            guest: guest.clone(),
            room,
            present: Vec::new(),
            received: frames.subscribe(),
            ended,
            node: Arc::clone(&self.node),
        };

        let present: Option<Vec<String>> = self
            .redis
            .script(CONNECT)?
            .arg(guest.id.to_string())
            .arg(&guest.name)
            .arg(room.to_string())
            .arg(connection.id.to_string())
            .arg(self.redis.presence_ttl.as_millis() as u64)
            .await?;
        let Some(present) = present else {
            return Ok(None);
        };
        connection.present = present
            .as_chunks::<3>()
            .0
            .iter()
            .map(|[id, name, reconnecting]| {
                Ok(PresentMember {
                    guest: Guest {
                        id: id.parse()?,
                        name: name.clone(),
                    },
                    reconnecting: reconnecting == "1",
                })
            })
            .collect::<laravel::Result<_>>()?;

        self.node.lock().unwrap().connections_by_guest.insert(
            guest.id,
            CurrentConnection {
                id: connection.id,
                room,
                end,
            },
        );

        Ok(Some(connection))
    }

    /// Publishes a Message to the Room's Members on every node, the sender included.
    pub async fn send(&self, connection: &Connection, body: String) -> laravel::Result<()> {
        let message = RoomEvent::Message {
            from: connection.guest.clone(),
            body,
        };
        let _listening_nodes = redis::default_connection()?
            .publish(&self.redis.events_of(connection.room), message)
            .await?;

        Ok(())
    }

    /// The connection dropped without a clean close, so the Member keeps their place while they Reconnect.
    pub async fn lose(&self, connection: &Connection) -> laravel::Result<()> {
        let _held: i64 = self
            .redis
            .script(LOSE)?
            .arg(connection.guest.id.to_string())
            .arg(connection.room.to_string())
            .arg(connection.id.to_string())
            .arg(self.redis.grace_period.as_millis() as u64)
            .await?;

        Ok(())
    }

    /// Moves Members whose heartbeats stopped into their grace period, and makes those whose grace period
    /// ended leave, every heartbeat for as long as the node runs. Every node sweeps, so a crashed node's
    /// Members are found by the others.
    pub fn sweep(&self) {
        let redis = Arc::clone(&self.redis);
        let mut sweeps = tokio::time::interval(self.heartbeat);
        sweeps.set_missed_tick_behavior(MissedTickBehavior::Delay);

        laravel::task::spawn(async move {
            loop {
                sweeps.tick().await;
                if let Err(error) = redis.sweep().await {
                    tracing::warn!(%error, "Couldn't sweep Rooms presence in Redis");
                }
            }
        });
    }

    pub async fn leave(&self, connection: &Connection) -> laravel::Result<()> {
        let _freed: i64 = self
            .redis
            .script(LEAVE)?
            .arg(connection.guest.id.to_string())
            .arg(connection.room.to_string())
            .arg(connection.id.to_string())
            .await?;

        Ok(())
    }

    async fn listen(&self, room: Ulid, lifetime_left: Duration) -> laravel::Result<broadcast::Sender<ServerFrame>> {
        let events = redis::default_connection()?
            .subscribe(self.redis.events_of(room))
            .await?;

        let mut node = self.node.lock().unwrap();
        // Another Member may have arrived here while this one subscribed; dropping `events` unsubscribes.
        if let Some(frames) = node.attach(room) {
            return Ok(frames);
        }

        let (frames, _) = broadcast::channel(256);
        let listener = laravel::task::spawn(relay(
            room,
            events,
            lifetime_left,
            self.heartbeat,
            frames.clone(),
            Arc::clone(&self.node),
            Arc::clone(&self.redis),
        ));
        node.rooms.insert(
            room,
            NodeRoom {
                frames: frames.clone(),
                connections: 1,
                listener: listener.abort_handle(),
            },
        );

        Ok(frames)
    }
}

/// Fans a Room's events out to this node's Members, and keeps their presence alive, until the Room closes
/// or its last local Member leaves.
async fn relay(
    room: Ulid,
    mut events: Subscription,
    lifetime_left: Duration,
    heartbeat: Duration,
    frames: broadcast::Sender<ServerFrame>,
    node: Arc<Mutex<Node>>,
    redis: Arc<RoomKeys>,
) {
    let closing = tokio::time::sleep(lifetime_left);
    tokio::pin!(closing);
    let mut heartbeats = tokio::time::interval_at(Instant::now() + heartbeat, heartbeat);
    heartbeats.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = &mut closing => {
                if let Err(error) = redis.close(room).await {
                    tracing::warn!(%room, %error, "Couldn't close a Room in Redis");
                }
                node.lock().unwrap().close(room);
                return;
            }
            _ = heartbeats.tick() => {
                let connections = node.lock().unwrap().connections_in(room);
                if let Err(error) = redis.heartbeat(&connections).await {
                    tracing::warn!(%room, %error, "Couldn't refresh presence in Redis");
                }
            }
            event = events.next() => match event.map(|event| event.json::<RoomEvent>()) {
                Some(Ok(RoomEvent::Message { from, body })) => {
                    frames.send(ServerFrame::Message { from, body }).ok();
                }
                Some(Ok(RoomEvent::Presence(presence))) => {
                    frames.send(ServerFrame::Presence(presence)).ok();
                }
                Some(Ok(RoomEvent::Ended { guest, connection, reason })) => {
                    node.lock().unwrap().end(guest, connection, reason);
                }
                Some(Err(error)) => tracing::warn!(%room, %error, "Ignored an unreadable Room event"),
                None => {
                    tracing::error!(%room, "Lost the Room's Redis subscription, so its Members here are disconnected");
                    node.lock().unwrap().rooms.remove(&room);
                    return;
                }
            },
        }
    }
}

impl RoomKeys {
    /// Every Rooms script takes the key prefix as its first argument.
    fn script<T>(&self, body: &str) -> laravel::Result<PendingScript<T>> {
        Ok(redis::default_connection()?.eval(body).arg(&self.prefix))
    }

    fn events_of(&self, room: Ulid) -> String {
        format!("{}room:{room}:events", self.prefix)
    }

    async fn close(&self, room: Ulid) -> laravel::Result<()> {
        let _closed_here: i64 = self.script(CLOSE)?.arg(room.to_string()).await?;

        Ok(())
    }

    async fn sweep(&self) -> laravel::Result<()> {
        let _: i64 = self.script(SWEEP)?.arg(self.grace_period.as_millis() as u64).await?;

        Ok(())
    }

    async fn heartbeat(&self, connections: &[(Ulid, Ulid)]) -> laravel::Result<()> {
        let mut script = self.script(HEARTBEAT)?.arg(self.presence_ttl.as_millis() as u64);
        for (guest, connection) in connections {
            script = script.arg(guest.to_string()).arg(connection.to_string());
        }
        let _: i64 = script.await?;

        Ok(())
    }
}

impl Node {
    fn attach(&mut self, room: Ulid) -> Option<broadcast::Sender<ServerFrame>> {
        let node_room = self.rooms.get_mut(&room)?;
        node_room.connections += 1;

        Some(node_room.frames.clone())
    }

    /// Each local Guest in the Room with their current connection.
    fn connections_in(&self, room: Ulid) -> Vec<(Ulid, Ulid)> {
        self.connections_by_guest
            .iter()
            .filter(|(_, current)| current.room == room)
            .map(|(guest, current)| (*guest, current.id))
            .collect()
    }

    /// Ends the Guest's connection only while it's still the one named, never a newer one.
    fn end(&mut self, guest: Ulid, connection: Ulid, reason: EndReason) {
        if let Some(current) = self.forget_connection(guest, connection) {
            current.end.send(reason).ok();
        }
    }

    fn forget_connection(&mut self, guest: Ulid, connection: Ulid) -> Option<CurrentConnection> {
        if self
            .connections_by_guest
            .get(&guest)
            .is_some_and(|current| current.id == connection)
        {
            return self.connections_by_guest.remove(&guest);
        }

        None
    }

    /// Members hear `room_closed` before the Room stops fanning out here...
    fn close(&mut self, room: Ulid) {
        if let Some(node_room) = self.rooms.remove(&room) {
            node_room.frames.send(ServerFrame::RoomClosed).ok();
        }
    }

    fn forget(&mut self, connection: &Connection) {
        self.forget_connection(connection.guest.id, connection.id);

        let Some(node_room) = self.rooms.get_mut(&connection.room) else {
            return;
        };
        node_room.connections -= 1;
        if node_room.connections == 0 {
            node_room.listener.abort();
            self.rooms.remove(&connection.room);
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let node = Arc::clone(&self.node);
        node.lock().unwrap().forget(self);
    }
}
