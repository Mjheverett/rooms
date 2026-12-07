use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use laravel::context::Context;
use laravel::prelude::*;
use laravel::str::Ulid;
use tokio::sync::broadcast::error::RecvError;

use crate::services::rooms::{ClientFrame, Connection, EndReason, Presence, Rooms, ServerFrame};
use crate::support::guest::Guest;

/// Close codes the client acts on. Anything else that isn't a clean close means it should Reconnect.
const RECONNECT: u16 = 4000;
const REPLACED: u16 = 4001;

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
            let ending = relay(&mut outgoing, &mut incoming, &rooms, &mut connection).await;

            // Update Redis before the socket closes, so a client that sees the close finds it done...
            let updated = match ending {
                Ending::Left => rooms.leave(&connection).await,
                Ending::Lost => rooms.lose(&connection).await,
                Ending::RoomClosed | Ending::Ended(_) => Ok(()),
            };
            if let Err(error) = updated {
                tracing::warn!(%room, %error, "Couldn't update the Member's place in Redis");
            }

            let close = match ending {
                Ending::Left | Ending::RoomClosed => None,
                Ending::Ended(EndReason::Replaced) => Some(close_frame(REPLACED, "replaced")),
                Ending::Lost | Ending::Ended(EndReason::Lost) => Some(close_frame(RECONNECT, "reconnect")),
            };
            outgoing.send(Message::Close(close)).await.ok();
        })
    })))
}

enum Ending {
    /// The client closed the socket cleanly, such as by navigating away, so the Member leaves.
    Left,
    /// The connection broke, or this node can no longer serve the Room, so the Member keeps their place.
    Lost,
    RoomClosed,
    /// Redis ended the connection; it has already updated the Member's place.
    Ended(EndReason),
}

async fn relay(
    outgoing: &mut SplitSink<WebSocket, Message>,
    incoming: &mut SplitStream<WebSocket>,
    rooms: &Rooms,
    connection: &mut Connection,
) -> Ending {
    let members = std::mem::take(&mut connection.present);
    if send(outgoing, &ServerFrame::Presence(Presence::Members { members }))
        .await
        .is_err()
    {
        return Ending::Lost;
    }

    loop {
        tokio::select! {
            // Room frames first, so `room_closed` is delivered before the ended signal from closing...
            biased;
            frame = connection.received.recv() => match frame {
                Ok(frame) => {
                    if send(outgoing, &frame).await.is_err() {
                        return Ending::Lost;
                    }
                    if matches!(frame, ServerFrame::RoomClosed) {
                        return Ending::RoomClosed;
                    }
                }
                // Slow Members miss Messages until backpressure (milestone 5) decides a policy...
                Err(RecvError::Lagged(_)) => {}
                // This node lost the Room's subscription; another node may still serve it.
                Err(RecvError::Closed) => return Ending::Lost,
            },
            reason = &mut connection.ended => return reason.map_or(Ending::Lost, Ending::Ended),
            message = incoming.next() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(ClientFrame::Message { body }) = serde_json::from_str(&text)
                        && let Err(error) = rooms.send(connection, body).await
                    {
                        tracing::warn!(room = %connection.room, %error, "Couldn't publish a Message");
                    }
                }
                Some(Ok(Message::Close(_))) => return Ending::Left,
                Some(Err(_)) | None => return Ending::Lost,
                Some(Ok(_)) => {}
            },
        }
    }
}

fn close_frame(code: u16, reason: &'static str) -> CloseFrame {
    CloseFrame {
        code,
        reason: reason.into(),
    }
}

async fn send(outgoing: &mut SplitSink<WebSocket, Message>, frame: &ServerFrame) -> Result<(), axum::Error> {
    let text = serde_json::to_string(frame).expect("frames serialize");

    outgoing.send(Message::text(text)).await
}
