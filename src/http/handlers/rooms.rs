use laravel::inertia::{self, props};
use laravel::prelude::*;
use laravel::str::Ulid;

use crate::http::handlers::joins;
use crate::services::rooms::Rooms;
use crate::support::guest::Guest;

pub async fn show(Params(room): Params<Ulid>, session: Session, rooms: Inject<Rooms>) -> Response {
    let Some(guest) = session.get::<Guest>(Guest::SESSION_KEY) else {
        return redirect!(joins::create).into_response();
    };
    if !rooms.holds_place(room, &guest) {
        return redirect!(joins::create).into_response();
    }
    let Some(lifetime_left) = rooms.lifetime_left(room) else {
        return redirect!(joins::create).into_response();
    };

    inertia::render(
        "Rooms/Show",
        props! { room, guest, lifetime_left => lifetime_left.as_secs() },
    )
    .into_response()
}
