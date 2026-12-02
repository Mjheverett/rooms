use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::redis::{self, PendingScript};
use laravel::str::{self, Ulid};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, oneshot};
use tokio::task::AbortHandle;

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

/// Rooms and places live in Redis; each node keeps only its own sockets, timers and fan-out.
pub struct Rooms {
    capacity: usize,
    lifetime: Duration,
    redis: Arc<RoomKeys>,
    node: Arc<Mutex<Node>>,
}

struct RoomKeys {
    prefix: String,
}

#[derive(Default)]
struct Node {
    rooms: HashMap<Ulid, NodeRoom>,
    connections_by_guest: HashMap<Ulid, CurrentConnection>,
}

struct NodeRoom {
    frames: broadcast::Sender<ServerFrame>,
    connections: usize,
    lifetime_timer: AbortHandle,
}

struct CurrentConnection {
    id: Ulid,
    _ends_when_dropped: oneshot::Sender<()>,
}

/// A Member's one live link to their Room. A newer connection, or Joining again, ends it.
pub struct Connection {
    id: Ulid,
    guest: Ulid,
    pub room: Ulid,
    pub frames: broadcast::Sender<ServerFrame>,
    pub received: broadcast::Receiver<ServerFrame>,
    pub ended: oneshot::Receiver<()>,
    node: Arc<Mutex<Node>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Message { from: Guest, body: String },
    RoomClosed,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Message { body: String },
}

impl Rooms {
    pub fn new(settings: &RoomSettings) -> Self {
        Self {
            capacity: settings.capacity,
            lifetime: *settings.lifetime,
            redis: Arc::new(RoomKeys {
                prefix: settings.redis_prefix.clone(),
            }),
            node: Arc::default(),
        }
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
        self.node.lock().unwrap().end_connection(guest.id);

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
        let id = str::ulid();
        let lifetime_left: Option<u64> = self
            .redis
            .script(CONNECT)?
            .arg(guest.id.to_string())
            .arg(room.to_string())
            .arg(id.to_string())
            .await?;
        let Some(lifetime_left) = lifetime_left else {
            return Ok(None);
        };

        let mut node = self.node.lock().unwrap();
        let frames = match node.attach(room) {
            Some(frames) => frames,
            None => self.fan_out(&mut node, room, Duration::from_millis(lifetime_left)),
        };
        let (end, ended) = oneshot::channel();
        node.connections_by_guest.insert(
            guest.id,
            CurrentConnection {
                id,
                _ends_when_dropped: end,
            },
        );

        Ok(Some(Connection {
            id,
            guest: guest.id,
            room,
            received: frames.subscribe(),
            frames,
            ended,
            node: Arc::clone(&self.node),
        }))
    }

    pub async fn leave(&self, connection: &Connection) -> laravel::Result<()> {
        let _freed: i64 = self
            .redis
            .script(LEAVE)?
            .arg(connection.guest.to_string())
            .arg(connection.room.to_string())
            .arg(connection.id.to_string())
            .await?;

        Ok(())
    }

    fn fan_out(&self, node: &mut Node, room: Ulid, lifetime_left: Duration) -> broadcast::Sender<ServerFrame> {
        let (frames, _) = broadcast::channel(256);
        let shared = Arc::clone(&self.node);
        let redis = Arc::clone(&self.redis);
        let timer = laravel::task::spawn(async move {
            tokio::time::sleep(lifetime_left).await;
            if let Err(error) = redis.close(room).await {
                tracing::warn!(%room, %error, "Couldn't close a Room in Redis");
            }
            shared.lock().unwrap().close(room);
        });

        node.rooms.insert(
            room,
            NodeRoom {
                frames: frames.clone(),
                connections: 1,
                lifetime_timer: timer.abort_handle(),
            },
        );

        frames
    }
}

impl RoomKeys {
    /// Every Rooms script takes the key prefix as its first argument.
    fn script<T>(&self, body: &str) -> laravel::Result<PendingScript<T>> {
        Ok(redis::default_connection()?.eval(body).arg(&self.prefix))
    }

    async fn close(&self, room: Ulid) -> laravel::Result<()> {
        let _closed_here: i64 = self.script(CLOSE)?.arg(room.to_string()).await?;

        Ok(())
    }
}

impl Node {
    fn attach(&mut self, room: Ulid) -> Option<broadcast::Sender<ServerFrame>> {
        let node_room = self.rooms.get_mut(&room)?;
        node_room.connections += 1;

        Some(node_room.frames.clone())
    }

    fn end_connection(&mut self, guest: Ulid) {
        self.connections_by_guest.remove(&guest);
    }

    /// Members hear `room_closed` before the Room stops fanning out here...
    fn close(&mut self, room: Ulid) {
        if let Some(node_room) = self.rooms.remove(&room) {
            node_room.frames.send(ServerFrame::RoomClosed).ok();
        }
    }

    fn forget(&mut self, connection: &Connection) {
        if self
            .connections_by_guest
            .get(&connection.guest)
            .is_some_and(|current| current.id == connection.id)
        {
            self.connections_by_guest.remove(&connection.guest);
        }

        let Some(node_room) = self.rooms.get_mut(&connection.room) else {
            return;
        };
        node_room.connections -= 1;
        if node_room.connections == 0 {
            node_room.lifetime_timer.abort();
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
