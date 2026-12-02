use laravel::config::Section;

#[derive(Debug, Clone, Section)]
pub struct RoomSettings {
    #[env("ROOM_CAPACITY", default = 8)]
    pub capacity: usize,
}
