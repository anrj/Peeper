//! Peeper's core: a typed client for the Beeper Client API, served by both
//! Beeper Server (headless) and Beeper Desktop.
//!
//! - [`BeeperClient`]: HTTP calls (`/v1/*`), including first-run setup.
//! - [`EventStream`]: raw `/v1/ws` connection.
//! - [`EventLoop`]: reconnecting `/v1/ws` loop with heartbeats and gap detection.
//! - [`model`]: the JSON types those return.
//! - [`ChatId`], [`MessageId`], [`SortKey`], [`MessageKey`]: typed IDs.
//! - [`Secret`]: the token, hidden from `Debug` output.

mod client;
mod error;
mod events;
mod ids;
mod live;
pub mod model;
mod secret;
mod setup;
pub mod store;

pub use client::{BeeperClient, DEFAULT_DESKTOP_URL, DEFAULT_SERVER_URL};
pub use error::{Error, Result};
pub use events::{ChangedIds, ChangedMessages, EventStream, WsEvent};
pub use ids::{ChatId, MessageId, MessageKey, SortKey};
pub use live::{ConnectionState, EventLoop, LiveEvent};
pub use secret::Secret;
pub use store::{CacheConfig, ChatSnapshot, InboxSnapshot, PendingMessage, Store};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ChatsQuery;

    /// The app runs API calls on background tasks (`tokio::spawn`), which
    /// needs `Send`. This test fails to compile if a change breaks that.
    #[test]
    fn client_and_futures_can_move_between_threads() {
        fn assert_send<T: Send>(_: &T) {}
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<BeeperClient>();
        assert_send_sync::<Error>();
        assert_send_sync::<EventLoop>();
        assert_send_sync::<ConnectionState>();
        assert_send_sync::<Store>();
        assert_send_sync::<InboxSnapshot>();
        assert_send_sync::<ChatSnapshot>();
        assert_send_sync::<PendingMessage>();

        let client = BeeperClient::new(DEFAULT_SERVER_URL, None).unwrap();
        let chat = ChatId::new("!c:beeper.local");
        assert_send(&client.list_chats(&ChatsQuery::default()));
        assert_send(&client.send_message(&chat, "hi", None));
        assert_send(&EventStream::connect(&client));
    }
}
