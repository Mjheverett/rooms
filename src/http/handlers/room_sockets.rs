use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use laravel::prelude::*;
use laravel::str::Ulid;
use tokio::sync::broadcast::error::RecvError;

use crate::services::rooms::{ClientFrame, Connection, Rooms, ServerFrame};
use crate::support::guest::Guest;

pub async fn show(
    Params(room): Params<Ulid>,
    session: Session,
    rooms: Inject<Rooms>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let Some(guest) = session.get::<Guest>(Guest::SESSION_KEY) else {
        return laravel::abort(401).into_response();
    };
    let Some(mut connection) = rooms.connect(room, &guest) else {
        return laravel::abort(403).into_response();
    };

    Response::from_http(upgrade.on_upgrade(move |socket| async move {
        let (mut outgoing, mut incoming) = socket.split();
        relay(&mut outgoing, &mut incoming, &guest, &mut connection).await;
        // Leave before the socket drops, so a client that sees the close finds its place already free...
        rooms.leave(&connection, &guest);
        outgoing.send(Message::Close(None)).await.ok();
    }))
}

async fn relay(
    outgoing: &mut SplitSink<WebSocket, Message>,
    incoming: &mut SplitStream<WebSocket>,
    guest: &Guest,
    connection: &mut Connection,
) {
    let mut room = connection.frames.subscribe();

    loop {
        tokio::select! {
            // Room frames first, so `room_closed` is delivered before the ended signal from closing...
            biased;
            frame = room.recv() => match frame {
                Ok(frame) => {
                    let text = serde_json::to_string(&frame).expect("frames serialize");
                    if outgoing.send(Message::text(text)).await.is_err() {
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
                    if let Ok(ClientFrame::Message { body }) = serde_json::from_str(&text) {
                        connection.frames.send(ServerFrame::Message { from: guest.clone(), body }).ok();
                    }
                }
                Some(Ok(Message::Close(_)) | Err(_)) | None => return,
                Some(Ok(_)) => {}
            },
        }
    }
}
