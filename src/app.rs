use laravel::foundation::ApplicationBuilder;
use laravel::{Application, inertia, model};

use crate::config::rooms::RoomSettings;
use crate::http::middleware::{HandleInertiaRequests, example_middleware};
use crate::models::User;
use crate::routes;
use crate::services::rooms::Rooms;

pub fn configure() -> ApplicationBuilder {
    Application::configure()
        .with_migrations(laravel::db::migrations!("database/migrations"))
        .with_schema(laravel::db::schema!("database/schema"))
        .with_auth(|auth, _| {
            auth.session::<model::Users<User>>();
        })
        .with_routing(|routing, _| {
            routing
                .web(routes::web::routes)
                .api(routes::api::routes)
                .channels(routes::channels::routes)
                .health("/up");
        })
        .with_services(|app| {
            app.singleton(async |app| Ok(Rooms::new(app.config().section::<RoomSettings>())));
        })
        // Every node sweeps from the start, so a crashed node's Members are found even by idle nodes...
        .booted(async |app| {
            app.resolve::<Rooms>().await?.sweep();

            Ok(())
        })
        .with_middleware(|middleware, _| {
            middleware.web(|web| {
                web.append(inertia::middleware(HandleInertiaRequests))
                    .append(example_middleware);
            });
        })
}

pub fn create() -> Application {
    configure().create()
}
