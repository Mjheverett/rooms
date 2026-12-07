use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct RoomSettings {
    #[env("ROOM_CAPACITY", default = 8)]
    pub capacity: usize,
    #[env("ROOM_LIFETIME", seconds, default = 600)]
    pub lifetime: ExactDuration,
    /// How long a Member's presence lasts without a heartbeat from the node holding their socket.
    #[env("ROOM_PRESENCE_TTL", seconds, default = 15)]
    pub presence_ttl: ExactDuration,
    #[env("ROOM_HEARTBEAT", seconds, default = 5)]
    pub heartbeat: ExactDuration,
    #[env("ROOMS_REDIS_PREFIX", default = "rooms:")]
    pub redis_prefix: String,
}
