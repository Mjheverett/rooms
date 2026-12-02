use laravel::prelude::*;

use crate::http::handlers::{guests, joins, room_sockets, rooms};

pub fn routes(route: &mut Router) {
    route.get("/", joins::create);
    route.post("/guest", guests::store);
    route.post("/joins", joins::store);
    route.get("/rooms/{room}", rooms::show);
    route.get("/rooms/{room}/socket", room_sockets::show);

    route.fallback(async || laravel::abort(404));
}
