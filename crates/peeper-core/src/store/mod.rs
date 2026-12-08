//! Synchronized in-memory state layer between [`BeeperClient`](crate::BeeperClient)
//! / [`EventLoop`](crate::EventLoop) and the UI.
//!
//! - [`Store`] runs a background driver that consumes `/v1/ws` events, coalesces
//!   follow-up `get_chat` fetches, resyncs on reconnect or sequence gaps, and
//!   manages a bounded LRU cache of recently opened chats.
//! - [`InboxSnapshot`] and [`ChatSnapshot`] are published over `watch` channels
//!   as cheap `Arc` snapshots so the UI can simply render the latest state.

mod driver;
mod state;

pub use driver::Store;
pub use state::{
    CacheConfig, ChatSnapshot, DEFAULT_CLOSED_CHAT_MESSAGE_CAP, DEFAULT_MAX_CACHED_CHATS,
    InboxSnapshot, PendingMessage,
};
