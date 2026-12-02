use laravel::testing::prelude::*;

#[laravel::test]
async fn the_join_page_asks_a_new_guest_for_a_display_name(app: Application) {
    app.get("/")
        .await
        .assert_ok()
        .assert_inertia()
        .component("Join")
        .equals("guest", serde_json::Value::Null);
}

#[laravel::test]
async fn the_join_page_shows_the_guest_their_display_name(app: Application) {
    let guest = app.post("/guest").form([("name", "Ana")]).await;

    app.get("/")
        .with_cookies_from(&guest)
        .await
        .assert_inertia()
        .component("Join")
        .equals("guest.name", "Ana");
}

#[laravel::test]
async fn joining_needs_a_display_name_first(app: Application) {
    app.post("/joins").await.assert_redirect_to("/");
}

#[laravel::test]
async fn joining_lands_the_guest_on_their_room(app: Application) {
    let guest = app.post("/guest").form([("name", "Ana")]).await;
    let join = app.post("/joins").with_cookies_from(&guest).await;
    let room = join.header("location").expect("Join redirects to the Room").to_owned();

    assert!(room.contains("/rooms/"), "redirected to {room}");
    app.get(&room)
        .with_cookies_from(&guest)
        .await
        .assert_inertia()
        .component("Rooms/Show")
        .equals("guest.name", "Ana")
        .has("room")
        .satisfies("lifetime_left", |seconds: u64| (595..=600).contains(&seconds));
}

#[laravel::test]
async fn a_room_page_sends_guests_without_a_place_back_to_join(app: Application) {
    let ana = app.post("/guest").form([("name", "Ana")]).await;
    let join = app.post("/joins").with_cookies_from(&ana).await;
    let room = join.header("location").unwrap().to_owned();
    let bo = app.post("/guest").form([("name", "Bo")]).await;

    app.get(&room).with_cookies_from(&bo).await.assert_redirect_to("/");
}
