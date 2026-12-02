use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::str::{self, Ulid};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, oneshot};
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::config::rooms::RoomSettings;
use crate::support::guest::Guest;

/// The Rooms open on this node and the Guests holding places in them.
pub struct Rooms {
    capacity: usize,
    lifetime: Duration,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    rooms: HashMap<Ulid, Room>,
    places_by_guest: HashMap<Ulid, Place>,
    next_connection: u64,
}

struct Room {
    members: HashSet<Ulid>,
    frames: broadcast::Sender<ServerFrame>,
    closes_at: Instant,
    lifetime_timer: Option<AbortHandle>,
}

struct Place {
    room: Ulid,
    connection: Option<(u64, oneshot::Sender<()>)>,
}

/// A Member's one live link to their Room. A newer connection, or Joining again, ends it.
pub struct Connection {
    id: u64,
    pub room: Ulid,
    pub frames: broadcast::Sender<ServerFrame>,
    pub ended: oneshot::Receiver<()>,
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
            state: Arc::default(),
        }
    }

    pub fn place(&self, guest: &Guest) -> Ulid {
        let mut state = self.state.lock().unwrap();
        state.leave(&guest.id);

        let room = self
            .best_room_for_joining(&state)
            .unwrap_or_else(|| self.open(&mut state));

        state.rooms.get_mut(&room).unwrap().members.insert(guest.id);
        state.places_by_guest.insert(guest.id, Place { room, connection: None });

        room
    }

    pub fn lifetime_left(&self, room: Ulid) -> Option<Duration> {
        let state = self.state.lock().unwrap();

        state.rooms.get(&room).map(|room| room.lifetime_left(Instant::now()))
    }

    pub fn holds_place(&self, room: Ulid, guest: &Guest) -> bool {
        self.state.lock().unwrap().place_in(room, guest).is_some()
    }

    pub fn connect(&self, room: Ulid, guest: &Guest) -> Option<Connection> {
        let mut state = self.state.lock().unwrap();
        let frames = state.rooms.get(&room)?.frames.clone();
        let id = state.next_connection;
        state.next_connection += 1;

        let place = state.place_in(room, guest)?;
        let (end, ended) = oneshot::channel();
        place.connection = Some((id, end));

        Some(Connection {
            id,
            room,
            frames,
            ended,
        })
    }

    /// Frees the place, unless a newer connection has taken it over.
    pub fn leave(&self, connection: &Connection, guest: &Guest) {
        let mut state = self.state.lock().unwrap();
        let is_current = state
            .place_in(connection.room, guest)
            .is_some_and(|place| matches!(place.connection, Some((id, _)) if id == connection.id));

        if is_current {
            state.leave(&guest.id);
        }
    }

    fn best_room_for_joining(&self, state: &State) -> Option<Ulid> {
        let now = Instant::now();

        state
            .rooms
            .iter()
            .filter(|(_, room)| room.members.len() < self.capacity)
            .filter(|(_, room)| room.lifetime_left(now) >= self.lifetime / 2)
            .max_by_key(|(_, room)| room.closes_at)
            .map(|(id, _)| *id)
    }

    fn open(&self, state: &mut State) -> Ulid {
        let id = str::ulid();
        let (frames, _) = broadcast::channel(256);
        let closes_at = Instant::now() + self.lifetime;
        state.rooms.insert(
            id,
            Room {
                members: HashSet::new(),
                frames,
                closes_at,
                lifetime_timer: None,
            },
        );

        let shared = Arc::clone(&self.state);
        let timer = tokio::spawn(async move {
            tokio::time::sleep_until(closes_at).await;
            shared.lock().unwrap().close(id);
        });
        state.rooms.get_mut(&id).unwrap().lifetime_timer = Some(timer.abort_handle());

        id
    }
}

impl State {
    /// Tells any remaining Members first, then forgets the Room so it can never reopen.
    fn close(&mut self, id: Ulid) {
        let Some(room) = self.rooms.remove(&id) else {
            return;
        };
        if let Some(timer) = room.lifetime_timer {
            timer.abort();
        }
        if room.members.is_empty() {
            return;
        }

        room.frames.send(ServerFrame::RoomClosed).ok();
        for member in &room.members {
            self.places_by_guest.remove(member);
        }
    }

    fn place_in(&mut self, room: Ulid, guest: &Guest) -> Option<&mut Place> {
        self.places_by_guest
            .get_mut(&guest.id)
            .filter(|place| place.room == room)
    }

    fn leave(&mut self, guest: &Ulid) {
        let Some(place) = self.places_by_guest.remove(guest) else {
            return;
        };
        let Some(room) = self.rooms.get_mut(&place.room) else {
            return;
        };
        room.members.remove(guest);
        if room.members.is_empty() {
            self.close(place.room);
        }
    }
}

impl Room {
    fn lifetime_left(&self, now: Instant) -> Duration {
        self.closes_at.saturating_duration_since(now)
    }
}
