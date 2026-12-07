use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use laravel::context::Context;
use laravel::prelude::*;
use laravel::str::Ulid;
use tokio::sync::broadcast::error::RecvError;

use crate::services::rooms::{ClientFrame, Connection, Presence, Rooms, ServerFrame};
use crate::support::guest::Guest;

pub async fn show(
    Params(room): Params<Ulid>,
    session: Session,
    rooms: Inject<Rooms>,
    upgrade: WebSocketUpgrade,
) -> laravel::Result<Response> {
    let Some(guest) = session.get::<Guest>(Guest::SESSION_KEY) else {
        return Ok(laravel::abort(401).into_response());
    };
    let Some(mut connection) = rooms.connect(room, &guest).await? else {
        return Ok(laravel::abort(403).into_response());
    };

    // axum runs the socket on a task of its own, outside the request, so carry the app's context in...
    let context = Context::current().expect("handlers run inside the application");

    Ok(Response::from_http(upgrade.on_upgrade(move |socket| {
        context.scope(async move {
            let (mut outgoing, mut incoming) = socket.split();
            relay(&mut outgoing, &mut incoming, &rooms, &mut connection).await;
            // Leave before the socket drops, so a client that sees the close finds its place already free...
            if let Err(error) = rooms.leave(&connection).await {
                tracing::warn!(%room, %error, "Couldn't free a place in Redis");
            }
            outgoing.send(Message::Close(None)).await.ok();
        })
    })))
}

async fn relay(
    outgoing: &mut SplitSink<WebSocket, Message>,
    incoming: &mut SplitStream<WebSocket>,
    rooms: &Rooms,
    connection: &mut Connection,
) {
    let members = std::mem::take(&mut connection.present);
    if send(outgoing, &ServerFrame::Presence(Presence::Members { members }))
        .await
        .is_err()
    {
        return;
    }

    loop {
        tokio::select! {
            // Room frames first, so `room_closed` is delivered before the ended signal from closing...
            biased;
            frame = connection.received.recv() => match frame {
                Ok(frame) => {
                    if send(outgoing, &frame).await.is_err() {
                        return;
                    }
                    if matches!(frame, ServerFrame::RoomClosed) {
                        return;
                    }
                }
                // Slow Members miss Messages until backpressure (milestone 5) decides a policy...
                Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return,
            },
            _ = &mut connection.ended => return,
            message = incoming.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(ClientFrame::Message { body }) = serde_json::from_str(&text)
                        && let Err(error) = rooms.send(connection, body).await
                    {
                        tracing::warn!(room = %connection.room, %error, "Couldn't publish a Message");
                    }
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

async fn send(outgoing: &mut SplitSink<WebSocket, Message>, frame: &ServerFrame) -> Result<(), axum::Error> {
    let text = serde_json::to_string(frame).expect("frames serialize");

    outgoing.send(Message::text(text)).await
}
