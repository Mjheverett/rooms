use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use laravel::str::{self, Ulid};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, oneshot};

use crate::support::guest::Guest;

/// The Rooms open on this node and the Guests holding places in them.
pub struct Rooms {
    capacity: usize,
    state: Mutex<State>,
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
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Message { body: String },
}

impl Rooms {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::default(),
        }
    }

    pub fn place(&self, guest: &Guest) -> Ulid {
        let mut state = self.state.lock().unwrap();
        state.leave(&guest.id);

        let room = state
            .rooms
            .iter()
            .find(|(_, room)| room.members.len() < self.capacity)
            .map(|(id, _)| *id)
            .unwrap_or_else(|| state.open());

        state.rooms.get_mut(&room).unwrap().members.insert(guest.id);
        state.places_by_guest.insert(guest.id, Place { room, connection: None });

        room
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
}

impl State {
    fn open(&mut self) -> Ulid {
        let id = str::ulid();
        let (frames, _) = broadcast::channel(256);
        self.rooms.insert(
            id,
            Room {
                members: HashSet::new(),
                frames,
            },
        );

        id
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
        if let Some(room) = self.rooms.get_mut(&place.room) {
            room.members.remove(guest);
        }
    }
}
