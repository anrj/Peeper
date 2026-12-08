use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message as Frame;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

use crate::client::BeeperClient;
use crate::error::{Error, Result};
use crate::ids::ChatId;
use crate::model::{AppState, Message, Verification};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// An event from `/v1/ws`.
///
/// Delivery is at-most-once and nothing is replayed, so after a reconnect
/// refetch over HTTP to catch up.
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
pub enum WsEvent {
    #[serde(rename = "ready")]
    Ready {},
    #[serde(rename = "subscriptions.updated")]
    SubscriptionsUpdated {},
    /// A chat changed. The event doesn't include the chat: refetch it with
    /// [`BeeperClient::get_chat`].
    #[serde(rename = "chat.upserted")]
    ChatUpserted(ChangedIds),
    #[serde(rename = "chat.deleted")]
    ChatDeleted(ChangedIds),
    /// Messages were added or changed. The same message can arrive more than
    /// once (Server sends a second upsert once the network confirms it), so
    /// apply these by [`Message::key`].
    #[serde(rename = "message.upserted")]
    MessageUpserted(ChangedMessages),
    #[serde(rename = "message.deleted")]
    MessageDeleted(ChangedIds),
    #[serde(rename = "app.state.updated")]
    AppStateUpdated {
        #[serde(rename = "appState")]
        app_state: AppState,
    },
    #[serde(rename = "verification.updated")]
    VerificationUpdated { verification: Verification },
    #[serde(rename = "verification.removed")]
    VerificationRemoved {},
    /// The server rejected something we sent.
    #[serde(rename = "error")]
    Error { code: String, message: String },
    /// An event type this version doesn't know yet.
    #[serde(other)]
    Unknown,
}

pub(crate) enum WsSignal {
    /// `seq` comes from the frame itself: the Server numbers every event it
    /// sends (`app.state.updated` too), not only the chat and message ones.
    Event {
        seq: Option<u64>,
        event: Box<WsEvent>,
    },
    Pong,
}

#[derive(Deserialize)]
struct Envelope {
    seq: Option<u64>,
}

/// Messages that were added or changed, all in one chat.
#[derive(Debug, Deserialize)]
pub struct ChangedMessages {
    /// Counts up per connection; a gap means events were missed.
    pub seq: u64,
    #[serde(rename = "chatID")]
    pub chat_id: ChatId,
    pub entries: Vec<Message>,
}

/// A chat or message change that only names what changed.
#[derive(Debug, Deserialize)]
pub struct ChangedIds {
    pub seq: u64,
    #[serde(rename = "chatID")]
    pub chat_id: ChatId,
    /// Chat IDs for chat events. For messages these aren't reliable IDs: the
    /// same message shows up once with its per-install `id` and once with its
    /// Matrix event ID (`$…`).
    pub ids: Vec<String>,
}

/// A live connection to `/v1/ws`.
pub struct EventStream {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl EventStream {
    /// Connects and subscribes to every chat plus setup state.
    pub async fn connect(client: &BeeperClient) -> Result<Self> {
        let mut stream = match timeout(CONNECT_TIMEOUT, Self::open(client)).await {
            Ok(opened) => opened?,
            Err(_elapsed) => return Err(Error::WebSocketTimeout),
        };

        let subscribe = json!({
            "type": "subscriptions.set",
            "chatIDs": ["*"],
            "app": { "state": true },
        });
        stream
            .socket
            .send(Frame::text(subscribe.to_string()))
            .await
            .map_err(Box::new)?;

        Ok(stream)
    }

    // Wait for `ready` before subscribing; the server rejects earlier requests.
    async fn open(client: &BeeperClient) -> Result<Self> {
        let token = client.token().ok_or(Error::MissingToken)?;
        let mut auth = HeaderValue::try_from(format!("Bearer {}", token.expose()))?;
        auth.set_sensitive(true); // keeps it out of the request's `Debug` output

        let mut request = client
            .ws_url()?
            .as_str()
            .into_client_request()
            .map_err(Box::new)?;
        request.headers_mut().insert(AUTHORIZATION, auth);

        let (socket, _response) = connect_async(request).await.map_err(Box::new)?;
        let mut stream = Self { socket };
        loop {
            match stream.next_event().await? {
                Some(WsEvent::Ready {}) => return Ok(stream),
                Some(_) => {}
                None => return Err(Error::WebSocketClosed),
            }
        }
    }

    /// The next event, or `None` once the server closes the connection.
    pub async fn next_event(&mut self) -> Result<Option<WsEvent>> {
        while let Some(signal) = self.next_signal().await? {
            if let WsSignal::Event { event, .. } = signal {
                return Ok(Some(*event));
            }
        }
        Ok(None)
    }

    pub(crate) async fn send_ping(&mut self) -> Result<()> {
        self.socket
            .send(Frame::Ping(tokio_tungstenite::tungstenite::Bytes::new()))
            .await
            .map_err(Box::new)?;
        Ok(())
    }

    /// Reads the next decoded event or `Pong` frame. Cancellation-safe.
    pub(crate) async fn next_signal(&mut self) -> Result<Option<WsSignal>> {
        while let Some(frame) = self.socket.next().await {
            // tungstenite answers incoming pings automatically.
            match frame.map_err(Box::new)? {
                Frame::Text(text) => {
                    let text = text.as_str();
                    let seq = serde_json::from_str::<Envelope>(text)?.seq;
                    let event = Box::new(serde_json::from_str(text)?);
                    return Ok(Some(WsSignal::Event { seq, event }));
                }
                Frame::Pong(_) => return Ok(Some(WsSignal::Pong)),
                Frame::Close(_) => return Ok(None),
                Frame::Ping(_) | Frame::Binary(_) | Frame::Frame(_) => {}
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: &str) -> WsEvent {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn decodes_control_events_with_extra_fields() {
        let ready = parse(r#"{"type":"ready","version":1,"chatIDs":[]}"#);
        assert!(matches!(ready, WsEvent::Ready {}));

        let unknown = parse(r#"{"type":"future.event","x":1}"#);
        assert!(matches!(unknown, WsEvent::Unknown));
    }

    #[test]
    fn decodes_message_upserted_entries_as_messages() {
        let event = parse(
            r#"{
                "type": "message.upserted", "seq": 4, "ts": "2026-12-06T21:38:00.000Z",
                "chatID": "!c:local", "ids": ["12"],
                "entries": [{
                    "id": "12", "chatID": "!c:local", "accountID": "acc", "senderID": "@u:local",
                    "timestamp": "2026-12-06T21:38:00.000Z", "sortKey": "9001", "text": "ping",
                    "mentions": null
                }]
            }"#,
        );
        let WsEvent::MessageUpserted(change) = event else {
            panic!("expected MessageUpserted, got {event:?}");
        };
        assert_eq!(change.seq, 4);
        assert_eq!(change.entries[0].sort_key.as_str(), "9001");
    }

    // Regression: Beeper Server 4.3.386 sends IDs without `entries`.
    #[test]
    fn decodes_chat_upserted_without_entries() {
        let event = parse(
            r#"{"type":"chat.upserted","chatID":"!aiRa:beeper.local","ids":["!aiRa:beeper.local"],"seq":3,"ts":"2026-12-06T23:09:29.440Z"}"#,
        );
        let WsEvent::ChatUpserted(changed) = event else {
            panic!("expected ChatUpserted, got {event:?}");
        };
        assert_eq!(changed.ids, ["!aiRa:beeper.local"]);
    }
}
