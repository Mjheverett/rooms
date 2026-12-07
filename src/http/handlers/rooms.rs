use laravel::inertia::{self, props};
use laravel::prelude::*;
use laravel::str::Ulid;

use crate::http::handlers::joins;
use crate::services::rooms::Rooms;
use crate::support::guest::Guest;

pub async fn show(Params(room): Params<Ulid>, session: Session, rooms: Inject<Rooms>) -> laravel::Result<Response> {
    let Some(guest) = session.get::<Guest>(Guest::SESSION_KEY) else {
        return Ok(redirect!(joins::create).into_response());
    };
    let Some(lifetime_left) = rooms.lifetime_left(room, &guest).await? else {
        return Ok(redirect!(joins::create).into_response());
    };

    Ok(inertia::render(
        "Rooms/Show",
        props! {
            room,
            guest,
            lifetime_left => lifetime_left.as_secs(),
            grace_period => rooms.grace_period().as_secs(),
        },
    )
    .into_response())
}
