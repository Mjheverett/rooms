use laravel::config::Section;
use laravel::time::ExactDuration;

#[derive(Debug, Clone, Section)]
pub struct RoomSettings {
    #[env("ROOM_CAPACITY", default = 8)]
    pub capacity: usize,
    #[env("ROOM_LIFETIME", seconds, default = 600)]
    pub lifetime: ExactDuration,
    #[env("ROOMS_REDIS_PREFIX", default = "rooms:")]
    pub redis_prefix: String,
}
