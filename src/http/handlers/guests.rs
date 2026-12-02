use laravel::prelude::*;

use crate::http::handlers::joins;
use crate::support::guest::Guest;

#[laravel::input]
#[validate(anyone)]
pub struct NewGuest {
    #[validate(required, max_length(24))]
    pub name: String,
}

pub async fn store(session: Session, Valid(input): Valid<NewGuest>) -> Redirect {
    session.put(Guest::SESSION_KEY, Guest::new(input.name));

    redirect!(joins::create)
}
