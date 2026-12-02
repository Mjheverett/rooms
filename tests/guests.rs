use laravel::testing::prelude::*;

#[laravel::test]
async fn a_guest_chooses_a_display_name(app: Application) {
    app.post("/guest")
        .form([("name", "Ana")])
        .await
        .assert_redirect_to("/")
        .assert_session_where("guest", |guest: serde_json::Value| {
            guest["name"] == "Ana" && guest["id"].is_string()
        });
}

#[laravel::test]
async fn a_display_name_is_required(app: Application) {
    app.post("/guest")
        .form([("name", "")])
        .await
        .assert_invalid(&["name"])
        .assert_session_missing("guest");
}

#[laravel::test]
async fn a_display_name_is_at_most_24_characters(app: Application) {
    app.post("/guest")
        .form([("name", "A".repeat(25))])
        .await
        .assert_invalid(&["name"]);

    app.post("/guest")
        .form([("name", "A".repeat(24))])
        .await
        .assert_valid(&["name"]);
}
