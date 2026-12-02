use laravel::inertia::{self, Page, props};
use laravel::prelude::*;

use crate::http::handlers::rooms;
use crate::services::rooms::Rooms;
use crate::support::guest::Guest;

pub async fn create(session: Session) -> Page {
    let guest: Option<Guest> = session.get(Guest::SESSION_KEY);

    inertia::render("Join", props! { guest })
}

pub async fn store(session: Session, rooms: Inject<Rooms>) -> laravel::Result<Redirect> {
    let Some(guest) = session.get::<Guest>(Guest::SESSION_KEY) else {
        return Ok(redirect!(create));
    };

    let room = rooms.place(&guest).await?;

    Ok(redirect!(rooms::show, room))
}
