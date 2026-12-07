use laravel::Application;
use laravel::foundation::ApplicationBuilder;

/// Create a fresh application for tests, reading `.env.testing` or `.env` with the overrides below.
pub fn create() -> Application {
    configure().create()
}

/// The settings every test app runs with, whether in the test's process or as a node process of its own.
pub const ENVS: [(&str, &str); 15] = [
    ("APP_ENV", "testing"),
    ("APP_DEBUG", "true"),
    ("BCRYPT_ROUNDS", "4"),
    ("BROADCAST_CONNECTION", "discard"),
    ("CACHE_STORE", "memory"),
    ("FEATURE_STORE", "memory"),
    ("INERTIA_SSR", "false"),
    ("MAIL_MAILER", "log"),
    ("OTEL_SDK_DISABLED", "true"),
    ("QUEUE_CONNECTION", "sync"),
    ("REDIS_DB", "15"),
    ("SEARCH_ENGINE", "database"),
    ("SESSION_DRIVER", "memory"),
    ("SMS_SENDER", "log"),
    ("WORKFLOW_STORE", "memory"),
];

pub fn configure() -> ApplicationBuilder {
    crate::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs(ENVS)
        // Each test's Rooms get their own keys, so tests running in parallel never share a Room...
        .with_env("ROOMS_REDIS_PREFIX", format!("test:{}:", laravel::str::ulid()))
}
