use laravel::str::{self, Ulid};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Guest {
    pub id: Ulid,
    pub name: String,
}

impl Guest {
    pub const SESSION_KEY: &str = "guest";

    pub fn new(name: impl Into<String>) -> Self {
        Self {
            id: str::ulid(),
            name: name.into(),
        }
    }
}
