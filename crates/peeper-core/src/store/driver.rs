use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::client::BeeperClient;
use crate::error::{Error, Result};
use crate::ids::{ChatId, MessageId};
use crate::live::{ConnectionState, EventLoop, LiveEvent};
use crate::model::{
    Chat, ChatSearchQuery, ChatsQuery, Direction, InboxFilter, Message, MessagesQuery, Page,
    SentMessage,
};
use crate::store::state::{CacheConfig, ChatSnapshot, InboxSnapshot, StoreState};

const COMMAND_CHANNEL_CAPACITY: usize = 128;
const INITIAL_INBOX_LIMIT: u32 = 50;
const UNREAD_SEARCH_LIMIT: u32 = 200;
const MAX_UNREAD_PAGES: usize = 5;

/// Synchronized in-memory store that bridges [`BeeperClient`] and [`EventLoop`]
/// into clean, read-only snapshots for the UI.
///
/// Dropping the `Store` stops its background task and internal [`EventLoop`].
/// Prefer awaiting [`Store::shutdown`] on clean exit.
#[derive(Debug)]
pub struct Store {
    inbox: watch::Receiver<Arc<InboxSnapshot>>,
    cmd_tx: mpsc::Sender<Command>,
    event_loop: Option<EventLoop>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl Store {
    /// Spawns a store with default cache limits.
    pub fn spawn(clients: watch::Receiver<Option<BeeperClient>>) -> Self {
        Self::spawn_with_config(clients, CacheConfig::default())
    }

    /// Spawns a store with custom cache limits (useful for tests or memory tuning).
    pub fn spawn_with_config(
        clients: watch::Receiver<Option<BeeperClient>>,
        config: CacheConfig,
    ) -> Self {
        let (event_loop, live_rx) = EventLoop::spawn(clients.clone());
        let conn_state_rx = event_loop.state();

        let (inbox_tx, inbox_rx) = watch::channel(Arc::new(InboxSnapshot::default()));
        let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let driver = Driver::new(
            config,
            clients,
            conn_state_rx,
            live_rx,
            cmd_rx,
            shutdown_rx,
            inbox_tx,
        );
        let task = tokio::spawn(driver.run());

        Self {
            inbox: inbox_rx,
            cmd_tx,
            event_loop: Some(event_loop),
            shutdown_tx,
            task: Some(task),
        }
    }

    /// Subscribes to inbox snapshots (chat list, badge count, connection & setup state).
    pub fn inbox(&self) -> watch::Receiver<Arc<InboxSnapshot>> {
        self.inbox.clone()
    }

    /// Opens a chat and returns a watcher for its messages and pending sends.
    ///
    /// If the chat is already in the LRU cache, the returned snapshot contains
    /// its messages immediately without an HTTP refetch.
    pub async fn open_chat(&self, chat_id: ChatId) -> Result<watch::Receiver<Arc<ChatSnapshot>>> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::OpenChat {
                chat_id,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        reply_rx.await.map_err(|_| Error::NotConnected)
    }

    /// Marks a chat as closed so it can be trimmed and managed by the LRU cache.
    pub async fn close_chat(&self, chat_id: ChatId) {
        let _ = self.cmd_tx.send(Command::CloseChat { chat_id }).await;
    }

    /// Requests the next (older) page of inbox chats if `InboxSnapshot::has_more` is `true`.
    pub async fn load_more_chats(&self) {
        let _ = self.cmd_tx.send(Command::LoadMoreChats).await;
    }

    /// Requests an older page of messages for an open chat if `ChatSnapshot::has_more` is `true`.
    pub async fn load_older_messages(&self, chat_id: ChatId) {
        let _ = self
            .cmd_tx
            .send(Command::LoadOlderMessages { chat_id })
            .await;
    }

    /// Sends a message, showing it immediately in `ChatSnapshot::pending` until confirmed.
    pub async fn send_message(
        &self,
        chat_id: ChatId,
        text: impl Into<String>,
        reply_to: Option<MessageId>,
    ) -> Result<SentMessage> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::SendMessage {
                chat_id,
                text: text.into(),
                reply_to,
                reply: tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        rx.await.map_err(|_| Error::NotConnected)?
    }

    /// Marks a chat read (up to `up_to`, or the entire chat when `None`).
    ///
    /// When `up_to` is `None`, the inbox unread count updates to `0` immediately
    /// and reconciles with the `Chat` returned by the server.
    pub async fn mark_read(&self, chat_id: ChatId, up_to: Option<MessageId>) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::MarkRead {
                chat_id,
                up_to,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        reply_rx.await.map_err(|_| Error::NotConnected)?
    }

    /// Marks a chat unread (from `from`, or the whole chat when `None`).
    pub async fn mark_unread(&self, chat_id: ChatId, from: Option<MessageId>) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::MarkUnread {
                chat_id,
                from,
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        reply_rx.await.map_err(|_| Error::NotConnected)?
    }

    /// Adds a reaction to a message, applying optimistically when the self participant is known.
    pub async fn add_reaction(
        &self,
        chat_id: ChatId,
        message_id: MessageId,
        key: impl Into<String>,
    ) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::AddReaction {
                chat_id,
                message_id,
                key: key.into(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        reply_rx.await.map_err(|_| Error::NotConnected)?
    }

    /// Removes the user's reaction from a message, applying optimistically when possible.
    pub async fn remove_reaction(
        &self,
        chat_id: ChatId,
        message_id: MessageId,
        key: impl Into<String>,
    ) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::RemoveReaction {
                chat_id,
                message_id,
                key: key.into(),
                reply: reply_tx,
            })
            .await
            .map_err(|_| Error::NotConnected)?;
        reply_rx.await.map_err(|_| Error::NotConnected)?
    }

    /// Forces an immediate WebSocket reconnect (e.g. after macOS wakes from sleep).
    pub fn reconnect_now(&self) {
        if let Some(event_loop) = &self.event_loop {
            event_loop.reconnect_now();
        }
    }

    /// Stops the store and its WebSocket loop, waiting for background tasks to exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        if let Some(event_loop) = self.event_loop.take() {
            event_loop.shutdown().await;
        }
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

enum Command {
    OpenChat {
        chat_id: ChatId,
        reply: oneshot::Sender<watch::Receiver<Arc<ChatSnapshot>>>,
    },
    CloseChat {
        chat_id: ChatId,
    },
    LoadMoreChats,
    LoadOlderMessages {
        chat_id: ChatId,
    },
    SendMessage {
        chat_id: ChatId,
        text: String,
        reply_to: Option<MessageId>,
        reply: oneshot::Sender<Result<SentMessage>>,
    },
    MarkRead {
        chat_id: ChatId,
        up_to: Option<MessageId>,
        reply: oneshot::Sender<Result<()>>,
    },
    MarkUnread {
        chat_id: ChatId,
        from: Option<MessageId>,
        reply: oneshot::Sender<Result<()>>,
    },
    AddReaction {
        chat_id: ChatId,
        message_id: MessageId,
        key: String,
        reply: oneshot::Sender<Result<()>>,
    },
    RemoveReaction {
        chat_id: ChatId,
        message_id: MessageId,
        key: String,
        reply: oneshot::Sender<Result<()>>,
    },
}

enum TaskOutcome {
    Resync {
        generation: u64,
        result: Result<(Page<Chat>, Vec<Chat>)>,
    },
    ChatsPage {
        generation: u64,
        result: Result<Page<Chat>>,
    },
    GetChat {
        chat_id: ChatId,
        generation: u64,
        result: Result<Chat>,
    },
    InitialMessages {
        chat_id: ChatId,
        generation: u64,
        result: Result<Page<Message>>,
    },
    OlderMessages {
        chat_id: ChatId,
        generation: u64,
        result: Result<Page<Message>>,
    },
    SingleMessage {
        result: Result<Message>,
    },
    SendMessage {
        chat_id: ChatId,
        local_id: u64,
        result: Result<SentMessage>,
        reply: oneshot::Sender<Result<SentMessage>>,
    },
    MarkRead {
        chat_id: ChatId,
        prev: Option<Arc<Chat>>,
        expected_gen: u64,
        result: Result<Chat>,
        reply: oneshot::Sender<Result<()>>,
    },
    MarkUnread {
        chat_id: ChatId,
        result: Result<Chat>,
        reply: oneshot::Sender<Result<()>>,
    },
    Reaction {
        chat_id: ChatId,
        message_id: MessageId,
        prev: Option<Arc<Message>>,
        result: Result<()>,
        reply: oneshot::Sender<Result<()>>,
    },
}

/// Coalesces per-chat `get_chat` requests (at most 1 in-flight + 1 queued)
/// and tracks generation numbers so stale responses are dropped.
#[derive(Debug, Default)]
struct ChatFetchTracker {
    entries: HashMap<ChatId, ChatFetchSlot>,
}

#[derive(Debug, Default)]
struct ChatFetchSlot {
    generation: u64,
    in_flight: bool,
    pending: bool,
}

impl ChatFetchTracker {
    /// Requests a refetch for `chat_id`. Returns `Some(gen)` if the caller should
    /// launch an HTTP `get_chat` right now, or `None` if one is already in flight
    /// (in which case a single follow-up is queued).
    fn request(&mut self, chat_id: &ChatId) -> Option<u64> {
        let slot = self.entries.entry(chat_id.clone()).or_default();
        slot.generation = slot.generation.wrapping_add(1);
        if slot.in_flight {
            slot.pending = true;
            None
        } else {
            slot.in_flight = true;
            slot.pending = false;
            Some(slot.generation)
        }
    }

    /// Bumps the generation for `chat_id` without launching a fetch (e.g. after
    /// `mark_read` or `mark_unread` supplied fresher chat data).
    fn bump(&mut self, chat_id: &ChatId) -> u64 {
        let slot = self.entries.entry(chat_id.clone()).or_default();
        slot.generation = slot.generation.wrapping_add(1);
        slot.generation
    }

    fn current_gen(&self, chat_id: &ChatId) -> u64 {
        self.entries.get(chat_id).map_or(0, |slot| slot.generation)
    }

    /// Marks an in-flight `get_chat` finished.
    ///
    /// Returns `(is_fresh, next_gen_to_spawn)`.
    fn finish(&mut self, chat_id: &ChatId, finished_gen: u64) -> (bool, Option<u64>) {
        let Some(slot) = self.entries.get_mut(chat_id) else {
            return (false, None);
        };
        slot.in_flight = false;
        let is_fresh = finished_gen == slot.generation;
        if slot.pending {
            slot.pending = false;
            slot.in_flight = true;
            (is_fresh, Some(slot.generation))
        } else {
            (is_fresh, None)
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
    }
}

struct Driver {
    state: StoreState,
    clients_rx: watch::Receiver<Option<BeeperClient>>,
    current_client: Option<BeeperClient>,
    conn_state_rx: watch::Receiver<ConnectionState>,
    live_rx: mpsc::Receiver<LiveEvent>,
    cmd_rx: mpsc::Receiver<Command>,
    shutdown_rx: watch::Receiver<bool>,
    inbox_tx: watch::Sender<Arc<InboxSnapshot>>,
    chat_watchers: HashMap<ChatId, watch::Sender<Arc<ChatSnapshot>>>,
    http_tasks: JoinSet<TaskOutcome>,
    chat_fetches: ChatFetchTracker,
    msg_generations: HashMap<ChatId, u64>,
    resync_generation: u64,
    loading_more_chats: bool,
}

impl Driver {
    fn new(
        config: CacheConfig,
        clients_rx: watch::Receiver<Option<BeeperClient>>,
        conn_state_rx: watch::Receiver<ConnectionState>,
        live_rx: mpsc::Receiver<LiveEvent>,
        cmd_rx: mpsc::Receiver<Command>,
        shutdown_rx: watch::Receiver<bool>,
        inbox_tx: watch::Sender<Arc<InboxSnapshot>>,
    ) -> Self {
        let current_client = clients_rx.borrow().clone();
        let initial_conn = conn_state_rx.borrow().clone();
        let mut state = StoreState::new(config);
        state.set_connection(initial_conn);
        let _ = inbox_tx.send(Arc::new(state.inbox_snapshot()));

        Self {
            state,
            clients_rx,
            current_client,
            conn_state_rx,
            live_rx,
            cmd_rx,
            shutdown_rx,
            inbox_tx,
            chat_watchers: HashMap::new(),
            http_tasks: JoinSet::new(),
            chat_fetches: ChatFetchTracker::default(),
            msg_generations: HashMap::new(),
            resync_generation: 0,
            loading_more_chats: false,
        }
    }

    async fn run(mut self) {
        loop {
            tokio::select! {
                biased;

                changed = self.shutdown_rx.changed() => {
                    if changed.is_err() || *self.shutdown_rx.borrow() {
                        break;
                    }
                }

                changed = self.clients_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    self.handle_client_change();
                }

                changed = self.conn_state_rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let conn = self.conn_state_rx.borrow().clone();
                    if self.state.set_connection(conn) {
                        self.publish_inbox();
                    }
                }

                event = self.live_rx.recv() => {
                    let Some(event) = event else {
                        break;
                    };
                    self.handle_live_event(event);
                }

                cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        break;
                    };
                    self.handle_command(cmd);
                }

                Some(joined) = self.http_tasks.join_next(), if !self.http_tasks.is_empty() => {
                    if let Ok(outcome) = joined {
                        self.handle_task_outcome(outcome);
                    }
                }
            }
        }
        self.http_tasks.abort_all();
    }

    fn handle_client_change(&mut self) {
        let next = self.clients_rx.borrow().clone();
        self.current_client = next;
        if self.current_client.is_none() {
            self.http_tasks.abort_all();
            self.chat_fetches.clear();
            self.msg_generations.clear();
            self.loading_more_chats = false;
            self.resync_generation = self.resync_generation.wrapping_add(1);
            let open_ids = self.state.reset();
            self.publish_inbox();
            for chat_id in open_ids {
                self.publish_chat(&chat_id);
            }
        }
    }

    fn handle_live_event(&mut self, event: LiveEvent) {
        match event {
            LiveEvent::Connected { .. } | LiveEvent::GapDetected { .. } => {
                self.start_resync();
            }
            LiveEvent::Event(ws_event) => {
                let effects = self.state.apply_ws_event(*ws_event);
                if effects.inbox_changed {
                    self.publish_inbox();
                }
                if effects.resync_needed {
                    self.start_resync();
                }
                for chat_id in effects.changed_chats {
                    self.publish_chat(&chat_id);
                }
                for chat_id in effects.fetch_chats {
                    self.request_chat_fetch(&chat_id);
                }
                for chat_id in effects.refetch_messages {
                    self.spawn_initial_messages(&chat_id);
                }
            }
        }
    }

    fn handle_command(&mut self, cmd: Command) {
        match cmd {
            Command::OpenChat { chat_id, reply } => self.cmd_open_chat(&chat_id, reply),
            Command::CloseChat { chat_id } => self.cmd_close_chat(&chat_id),
            Command::LoadMoreChats => self.spawn_more_chats(),
            Command::LoadOlderMessages { chat_id } => self.spawn_older_messages(&chat_id),
            Command::SendMessage {
                chat_id,
                text,
                reply_to,
                reply,
            } => self.cmd_send_message(chat_id, text, reply_to, reply),
            Command::MarkRead {
                chat_id,
                up_to,
                reply,
            } => self.cmd_mark_read(chat_id, up_to, reply),
            Command::MarkUnread {
                chat_id,
                from,
                reply,
            } => self.cmd_mark_unread(chat_id, from, reply),
            Command::AddReaction {
                chat_id,
                message_id,
                key,
                reply,
            } => self.cmd_reaction(chat_id, message_id, key, true, reply),
            Command::RemoveReaction {
                chat_id,
                message_id,
                key,
                reply,
            } => self.cmd_reaction(chat_id, message_id, key, false, reply),
        }
    }

    fn cmd_open_chat(
        &mut self,
        chat_id: &ChatId,
        reply: oneshot::Sender<watch::Receiver<Arc<ChatSnapshot>>>,
    ) {
        let should_fetch = self.state.open_chat(chat_id);
        let snapshot = Arc::new(self.state.chat_snapshot(chat_id));
        let rx = self
            .chat_watchers
            .entry(chat_id.clone())
            .and_modify(|tx| {
                let _ = tx.send(Arc::clone(&snapshot));
            })
            .or_insert_with(|| watch::channel(snapshot).0)
            .subscribe();
        let _ = reply.send(rx);
        if should_fetch {
            self.spawn_initial_messages(chat_id);
        }
    }

    fn cmd_close_chat(&mut self, chat_id: &ChatId) {
        self.state.close_chat(chat_id);
        if let Some(tx) = self.chat_watchers.get(chat_id) {
            if tx.receiver_count() == 0 {
                self.chat_watchers.remove(chat_id);
            } else {
                let _ = tx.send(Arc::new(self.state.chat_snapshot(chat_id)));
            }
        }
        self.prune_unused_watchers();
    }

    fn cmd_send_message(
        &mut self,
        chat_id: ChatId,
        text: String,
        reply_to: Option<MessageId>,
        reply: oneshot::Sender<Result<SentMessage>>,
    ) {
        let Some(client) = self.current_client.clone() else {
            let _ = reply.send(Err(Error::NotConnected));
            return;
        };
        let local_id = self
            .state
            .begin_send(&chat_id, text.clone(), reply_to.clone());
        self.publish_chat(&chat_id);
        self.http_tasks.spawn(async move {
            let result = client
                .send_message(&chat_id, &text, reply_to.as_ref())
                .await;
            TaskOutcome::SendMessage {
                chat_id,
                local_id,
                result,
                reply,
            }
        });
    }

    fn cmd_mark_read(
        &mut self,
        chat_id: ChatId,
        up_to: Option<MessageId>,
        reply: oneshot::Sender<Result<()>>,
    ) {
        let Some(client) = self.current_client.clone() else {
            let _ = reply.send(Err(Error::NotConnected));
            return;
        };
        let (prev, expected_gen) = if up_to.is_none() {
            let prev = self.state.apply_optimistic_mark_read(&chat_id);
            let expected_gen = self.chat_fetches.bump(&chat_id);
            self.publish_inbox();
            (prev, expected_gen)
        } else {
            (None, self.chat_fetches.current_gen(&chat_id))
        };
        self.http_tasks.spawn(async move {
            let result = client.mark_read(&chat_id, up_to.as_ref()).await;
            TaskOutcome::MarkRead {
                chat_id,
                prev,
                expected_gen,
                result,
                reply,
            }
        });
    }

    fn cmd_mark_unread(
        &mut self,
        chat_id: ChatId,
        from: Option<MessageId>,
        reply: oneshot::Sender<Result<()>>,
    ) {
        let Some(client) = self.current_client.clone() else {
            let _ = reply.send(Err(Error::NotConnected));
            return;
        };
        self.http_tasks.spawn(async move {
            let result = client.mark_unread(&chat_id, from.as_ref()).await;
            TaskOutcome::MarkUnread {
                chat_id,
                result,
                reply,
            }
        });
    }

    fn cmd_reaction(
        &mut self,
        chat_id: ChatId,
        message_id: MessageId,
        key: String,
        add: bool,
        reply: oneshot::Sender<Result<()>>,
    ) {
        let Some(client) = self.current_client.clone() else {
            let _ = reply.send(Err(Error::NotConnected));
            return;
        };
        let prev = if add {
            self.state
                .apply_optimistic_add_reaction(&chat_id, &message_id, &key)
        } else {
            self.state
                .apply_optimistic_remove_reaction(&chat_id, &message_id, &key)
        };
        if prev.is_some() {
            self.publish_chat(&chat_id);
        }
        self.http_tasks.spawn(async move {
            let result = if add {
                client.add_reaction(&chat_id, &message_id, &key).await
            } else {
                client.remove_reaction(&chat_id, &message_id, &key).await
            };
            TaskOutcome::Reaction {
                chat_id,
                message_id,
                prev,
                result,
                reply,
            }
        });
    }

    fn handle_task_outcome(&mut self, outcome: TaskOutcome) {
        match outcome {
            TaskOutcome::Resync { generation, result } => self.on_resync(generation, result),
            TaskOutcome::ChatsPage { generation, result } => {
                self.on_chats_page(generation, result);
            }
            TaskOutcome::GetChat {
                chat_id,
                generation,
                result,
            } => {
                let (is_fresh, next_gen) = self.chat_fetches.finish(&chat_id, generation);
                if is_fresh && let Ok(chat) = result {
                    self.state.upsert_chat(chat);
                    self.publish_inbox();
                }
                if let Some(next_gen) = next_gen {
                    self.spawn_get_chat(chat_id, next_gen);
                }
            }
            TaskOutcome::InitialMessages {
                chat_id,
                generation,
                result,
            } => self.on_messages(&chat_id, generation, true, result),
            TaskOutcome::OlderMessages {
                chat_id,
                generation,
                result,
            } => self.on_messages(&chat_id, generation, false, result),
            TaskOutcome::SingleMessage { result } => {
                if let Ok(msg) = result {
                    let chat_id = msg.chat_id.clone();
                    if self.state.upsert_single_message(msg) {
                        self.publish_chat(&chat_id);
                    }
                }
            }
            TaskOutcome::SendMessage {
                chat_id,
                local_id,
                result,
                reply,
            } => self.on_send_message(&chat_id, local_id, result, reply),
            TaskOutcome::MarkRead {
                chat_id,
                prev,
                expected_gen,
                result,
                reply,
            } => self.on_mark_read(&chat_id, prev, expected_gen, result, reply),
            TaskOutcome::MarkUnread {
                chat_id,
                result,
                reply,
            } => self.on_mark_unread(&chat_id, result, reply),
            TaskOutcome::Reaction {
                chat_id,
                message_id,
                prev,
                result,
                reply,
            } => self.on_reaction(chat_id, message_id, prev, result, reply),
        }
    }

    fn on_resync(&mut self, generation: u64, result: Result<(Page<Chat>, Vec<Chat>)>) {
        if generation != self.resync_generation {
            return;
        }
        match result {
            Ok((inbox_page, unread_chats)) => {
                for chat in &inbox_page.items {
                    self.chat_fetches.bump(&chat.id);
                }
                let open_to_refetch = self.state.apply_resync(inbox_page, unread_chats);
                self.publish_inbox();
                for chat_id in open_to_refetch {
                    self.publish_chat(&chat_id);
                    self.spawn_initial_messages(&chat_id);
                }
            }
            Err(err) => {
                self.state.set_syncing(false);
                self.state.set_inbox_error(Some(err.to_string()));
                self.publish_inbox();
            }
        }
    }

    fn on_chats_page(&mut self, generation: u64, result: Result<Page<Chat>>) {
        if generation != self.resync_generation {
            return;
        }
        self.loading_more_chats = false;
        match result {
            Ok(page) => {
                self.state.apply_chats_page(page);
                self.publish_inbox();
            }
            Err(err) => {
                self.state.set_inbox_error(Some(err.to_string()));
                self.publish_inbox();
            }
        }
    }

    fn on_messages(
        &mut self,
        chat_id: &ChatId,
        generation: u64,
        initial: bool,
        result: Result<Page<Message>>,
    ) {
        if self.msg_generations.get(chat_id).copied() != Some(generation) {
            return;
        }
        match result {
            Ok(page) if initial => self.state.apply_initial_messages(chat_id, page),
            Ok(page) => self.state.apply_older_messages(chat_id, page),
            Err(err) => self.state.apply_chat_load_error(chat_id, err.to_string()),
        }
        self.publish_chat(chat_id);
    }

    fn on_send_message(
        &mut self,
        chat_id: &ChatId,
        local_id: u64,
        result: Result<SentMessage>,
        reply: oneshot::Sender<Result<SentMessage>>,
    ) {
        match result {
            Ok(sent) => {
                if self.state.finish_send_ok(local_id, &sent) {
                    self.publish_chat(chat_id);
                }
                let _ = reply.send(Ok(sent));
            }
            Err(err) => {
                if self
                    .state
                    .finish_send_err(chat_id, local_id, err.to_string())
                {
                    self.publish_chat(chat_id);
                }
                let _ = reply.send(Err(err));
            }
        }
    }

    fn on_mark_read(
        &mut self,
        chat_id: &ChatId,
        prev: Option<Arc<Chat>>,
        expected_gen: u64,
        result: Result<Chat>,
        reply: oneshot::Sender<Result<()>>,
    ) {
        match result {
            Ok(chat) => {
                self.chat_fetches.bump(chat_id);
                self.state.upsert_chat(chat);
                self.publish_inbox();
                let _ = reply.send(Ok(()));
            }
            Err(err) => {
                if let Some(prev_chat) = prev
                    && self.chat_fetches.current_gen(chat_id) == expected_gen
                {
                    self.state.restore_chat(prev_chat);
                    self.publish_inbox();
                }
                let _ = reply.send(Err(err));
            }
        }
    }

    fn on_mark_unread(
        &mut self,
        chat_id: &ChatId,
        result: Result<Chat>,
        reply: oneshot::Sender<Result<()>>,
    ) {
        match result {
            Ok(chat) => {
                self.chat_fetches.bump(chat_id);
                self.state.upsert_chat(chat);
                self.publish_inbox();
                let _ = reply.send(Ok(()));
            }
            Err(err) => {
                let _ = reply.send(Err(err));
            }
        }
    }

    fn on_reaction(
        &mut self,
        chat_id: ChatId,
        message_id: MessageId,
        prev: Option<Arc<Message>>,
        result: Result<()>,
        reply: oneshot::Sender<Result<()>>,
    ) {
        match result {
            Ok(()) => {
                let _ = reply.send(Ok(()));
            }
            Err(err) => {
                if let Some(prev_msg) = prev {
                    self.state.restore_message(prev_msg);
                    self.publish_chat(&chat_id);
                }
                self.spawn_single_message(chat_id, message_id);
                let _ = reply.send(Err(err));
            }
        }
    }

    fn start_resync(&mut self) {
        let Some(client) = self.current_client.clone() else {
            return;
        };
        self.resync_generation = self.resync_generation.wrapping_add(1);
        self.loading_more_chats = false;
        let generation = self.resync_generation;
        if self.state.set_syncing(true) {
            self.publish_inbox();
        }
        self.http_tasks.spawn(async move {
            let result = fetch_resync(client).await;
            TaskOutcome::Resync { generation, result }
        });
    }

    fn spawn_more_chats(&mut self) {
        if self.loading_more_chats {
            return;
        }
        let Some(client) = self.current_client.clone() else {
            return;
        };
        let Some(cursor) = self.state.chats_oldest_cursor() else {
            return;
        };
        self.loading_more_chats = true;
        let generation = self.resync_generation;
        self.http_tasks.spawn(async move {
            let query = ChatsQuery {
                cursor: Some(cursor),
                direction: Some(Direction::Before),
                limit: Some(INITIAL_INBOX_LIMIT),
            };
            let result = client.list_chats(&query).await;
            TaskOutcome::ChatsPage { generation, result }
        });
    }

    fn request_chat_fetch(&mut self, chat_id: &ChatId) {
        if let Some(generation) = self.chat_fetches.request(chat_id) {
            self.spawn_get_chat(chat_id.clone(), generation);
        }
    }

    fn spawn_get_chat(&mut self, chat_id: ChatId, generation: u64) {
        let Some(client) = self.current_client.clone() else {
            return;
        };
        self.http_tasks.spawn(async move {
            let result = client.get_chat(&chat_id).await;
            TaskOutcome::GetChat {
                chat_id,
                generation,
                result,
            }
        });
    }

    fn spawn_initial_messages(&mut self, chat_id: &ChatId) {
        let Some(client) = self.current_client.clone() else {
            return;
        };
        let generation = self.next_msg_gen(chat_id);
        let chat_id = chat_id.clone();
        self.http_tasks.spawn(async move {
            let result = client
                .list_messages(&chat_id, &MessagesQuery::default())
                .await;
            TaskOutcome::InitialMessages {
                chat_id,
                generation,
                result,
            }
        });
    }

    fn spawn_older_messages(&mut self, chat_id: &ChatId) {
        let Some(client) = self.current_client.clone() else {
            return;
        };
        let Some(cursor) = self.state.begin_load_older(chat_id) else {
            return;
        };
        self.publish_chat(chat_id);
        let generation = self.next_msg_gen(chat_id);
        let chat_id = chat_id.clone();
        self.http_tasks.spawn(async move {
            let query = MessagesQuery {
                cursor: Some(cursor),
                direction: Some(Direction::Before),
            };
            let result = client.list_messages(&chat_id, &query).await;
            TaskOutcome::OlderMessages {
                chat_id,
                generation,
                result,
            }
        });
    }

    fn spawn_single_message(&mut self, chat_id: ChatId, message_id: MessageId) {
        let Some(client) = self.current_client.clone() else {
            return;
        };
        self.http_tasks.spawn(async move {
            let result = client.get_message(&chat_id, &message_id).await;
            TaskOutcome::SingleMessage { result }
        });
    }

    fn next_msg_gen(&mut self, chat_id: &ChatId) -> u64 {
        let entry = self.msg_generations.entry(chat_id.clone()).or_insert(0);
        *entry = entry.wrapping_add(1);
        *entry
    }

    fn publish_inbox(&self) {
        let _ = self.inbox_tx.send(Arc::new(self.state.inbox_snapshot()));
    }

    fn publish_chat(&self, chat_id: &ChatId) {
        if let Some(tx) = self.chat_watchers.get(chat_id) {
            let _ = tx.send(Arc::new(self.state.chat_snapshot(chat_id)));
        }
    }

    fn prune_unused_watchers(&mut self) {
        let state = &self.state;
        self.chat_watchers
            .retain(|id, tx| tx.receiver_count() > 0 || state.is_chat_open(id));
    }
}

async fn fetch_resync(client: BeeperClient) -> Result<(Page<Chat>, Vec<Chat>)> {
    let inbox_query = ChatsQuery {
        limit: Some(INITIAL_INBOX_LIMIT),
        ..Default::default()
    };
    tokio::try_join!(
        client.list_chats(&inbox_query),
        fetch_all_primary_unread(&client),
    )
}

async fn fetch_all_primary_unread(client: &BeeperClient) -> Result<Vec<Chat>> {
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..MAX_UNREAD_PAGES {
        let query = ChatSearchQuery {
            cursor: cursor.clone(),
            direction: cursor.as_ref().map(|_| Direction::Before),
            inbox: Some(InboxFilter::Primary),
            unread_only: Some(true),
            include_muted: Some(false),
            limit: Some(UNREAD_SEARCH_LIMIT),
            query: None,
        };
        let page = client.search_chats(&query).await?;
        all.extend(page.items);
        if !page.has_more || page.oldest_cursor.is_none() {
            break;
        }
        cursor = page.oldest_cursor;
    }
    Ok(all)
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio::time::timeout;
    use tokio_tungstenite::tungstenite::Message as Frame;

    use super::*;
    use crate::secret::Secret;

    #[test]
    fn fetch_tracker_coalesces_bursts_and_drops_stale_generations() {
        let mut tracker = ChatFetchTracker::default();
        let chat = ChatId::new("!c1");

        // Burst of 3 ChatUpserted events -> only 1 fetch spawned, 1 pending.
        assert_eq!(tracker.request(&chat), Some(1));
        assert_eq!(tracker.request(&chat), None);
        assert_eq!(tracker.request(&chat), None);

        // First fetch finishes -> stale (1 != 3), triggers one follow-up at gen 3.
        assert_eq!(tracker.finish(&chat, 1), (false, Some(3)));

        // Follow-up finishes -> fresh (3 == 3), no more pending.
        assert_eq!(tracker.finish(&chat, 3), (true, None));
    }

    #[test]
    fn fetch_tracker_bump_invalidates_in_flight_response() {
        let mut tracker = ChatFetchTracker::default();
        let chat = ChatId::new("!c1");

        assert_eq!(tracker.request(&chat), Some(1));
        assert_eq!(tracker.bump(&chat), 2);
        // Old in-flight get_chat(1) is rejected as stale, and does not respawn.
        assert_eq!(tracker.finish(&chat, 1), (false, None));
    }

    fn client_for(addr: SocketAddr) -> BeeperClient {
        BeeperClient::new(&format!("http://{addr}"), Some(Secret::new("tok"))).unwrap()
    }

    fn chat_json(id: &str, title: &str, unread: u64, with_preview: bool) -> String {
        let preview = if with_preview {
            format!(
                r#","preview":{{"id":"p1","chatID":"{id}","accountID":"acc","senderID":"@a","timestamp":"2026-12-08T12:00:00Z","sortKey":"10","type":"TEXT","text":"last msg"}}"#
            )
        } else {
            String::new()
        };
        format!(
            r#"{{"id":"{id}","accountID":"acc","network":"WhatsApp","title":"{title}","type":"single","participants":{{"items":[{{"id":"@me","isSelf":true}}],"hasMore":false,"total":1}},"lastActivity":"2026-12-08T12:00:00Z","unreadCount":{unread},"isArchived":false,"isMuted":false,"isLowPriority":false,"isPinned":false{preview}}}"#
        )
    }

    async fn read_http_target(stream: &mut tokio::net::TcpStream) -> String {
        let mut buf = vec![0u8; 4096];
        let mut total = 0;
        loop {
            let n = stream.read(&mut buf[total..]).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
            if buf[..total].windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
            if total == buf.len() {
                buf.resize(buf.len() * 2, 0);
            }
        }
        let req = String::from_utf8_lossy(&buf[..total]);
        req.lines().next().unwrap_or("").to_owned()
    }

    async fn write_http(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
        let resp = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).await.unwrap();
    }

    async fn serve_ws(
        tcp: tokio::net::TcpStream,
        mut rx: mpsc::Receiver<String>,
        ready: Arc<Notify>,
    ) {
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        ws.send(Frame::text(r#"{"type":"ready","version":1}"#))
            .await
            .unwrap();
        let _sub = ws.next().await;
        ready.notify_one();
        while let Some(frame) = rx.recv().await {
            if ws.send(Frame::text(frame)).await.is_err() {
                break;
            }
        }
    }

    async fn spawn_mock_server<F, Fut>(
        ws_push_rx: mpsc::Receiver<String>,
        ws_ready: Arc<Notify>,
        http_handler: F,
    ) -> (SocketAddr, JoinHandle<()>)
    where
        F: Fn(String, String) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = (&'static str, String)> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handler = Arc::new(http_handler);
        let task = tokio::spawn(async move {
            let mut ws_rx_slot = Some(ws_push_rx);
            while let Ok((mut tcp, _)) = listener.accept().await {
                let mut peek = [0u8; 32];
                let n = tcp.peek(&mut peek).await.unwrap_or(0);
                if String::from_utf8_lossy(&peek[..n]).starts_with("GET /v1/ws ") {
                    let rx = ws_rx_slot.take().unwrap();
                    tokio::spawn(serve_ws(tcp, rx, Arc::clone(&ws_ready)));
                } else {
                    let handler = Arc::clone(&handler);
                    tokio::spawn(async move {
                        let line = read_http_target(&mut tcp).await;
                        let mut parts = line.split_whitespace();
                        let method = parts.next().unwrap_or("").to_owned();
                        let target = parts.next().unwrap_or("").to_owned();
                        let (status, body) = handler(method, target).await;
                        write_http(&mut tcp, status, &body).await;
                    });
                }
            }
        });
        (addr, task)
    }

    async fn wait_inbox<F: Fn(&InboxSnapshot) -> bool>(
        rx: &mut watch::Receiver<Arc<InboxSnapshot>>,
        pred: F,
    ) {
        timeout(Duration::from_secs(5), async {
            loop {
                if pred(&rx.borrow()) {
                    break;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }

    async fn wait_chat<F: Fn(&ChatSnapshot) -> bool>(
        rx: &mut watch::Receiver<Arc<ChatSnapshot>>,
        pred: F,
    ) {
        timeout(Duration::from_secs(5), async {
            loop {
                if pred(&rx.borrow()) {
                    break;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn driver_syncs_coalesces_get_chat_and_preserves_preview() {
        let get_chat_calls = Arc::new(AtomicUsize::new(0));
        let release_first = Arc::new(Notify::new());
        let first_entered = Arc::new(Notify::new());
        let ws_ready = Arc::new(Notify::new());
        let (ws_push_tx, ws_push_rx) = mpsc::channel::<String>(16);

        let calls_srv = Arc::clone(&get_chat_calls);
        let release_srv = Arc::clone(&release_first);
        let entered_srv = Arc::clone(&first_entered);
        let (addr, server) = spawn_mock_server(ws_push_rx, Arc::clone(&ws_ready), move |_, target| {
            let calls = Arc::clone(&calls_srv);
            let release = Arc::clone(&release_srv);
            let entered = Arc::clone(&entered_srv);
            async move {
                if target.starts_with("/v1/chats/search") {
                    let body = format!(
                        r#"{{"items":[{}],"hasMore":false,"oldestCursor":null,"newestCursor":null}}"#,
                        chat_json("!c1", "Alice", 2, false)
                    );
                    ("200 OK", body)
                } else if target.starts_with("/v1/chats?") || target == "/v1/chats" {
                    let body = format!(
                        r#"{{"items":[{}],"hasMore":false,"oldestCursor":null,"newestCursor":null}}"#,
                        chat_json("!c1", "Alice", 2, true)
                    );
                    ("200 OK", body)
                } else if target == "/v1/chats/!c1" {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.notify_one();
                        release.notified().await;
                        ("200 OK", chat_json("!c1", "Alice Stale", 99, false))
                    } else {
                        ("200 OK", chat_json("!c1", "Alice Fresh", 5, false))
                    }
                } else {
                    (
                        "200 OK",
                        r#"{"items":[{"id":"m1","chatID":"!c1","accountID":"acc","senderID":"@a","timestamp":"2026-12-08T12:00:00Z","sortKey":"10","type":"TEXT","text":"hello"}],"hasMore":false,"oldestCursor":null,"newestCursor":null}"#.to_owned(),
                    )
                }
            }
        })
        .await;

        let (_client_tx, client_rx) = watch::channel(Some(client_for(addr)));
        let store = Store::spawn(client_rx);
        let mut inbox_rx = store.inbox();

        wait_inbox(&mut inbox_rx, |s| s.chats.len() == 1 && !s.syncing).await;
        assert_eq!(inbox_rx.borrow().total_unread, 2);
        ws_ready.notified().await;

        ws_push_tx
            .send(r#"{"type":"chat.upserted","seq":1,"chatID":"!c1","ids":["!c1"]}"#.to_owned())
            .await
            .unwrap();
        timeout(Duration::from_secs(5), first_entered.notified())
            .await
            .unwrap();

        for seq in 2..=4 {
            ws_push_tx
                .send(format!(
                    r#"{{"type":"chat.upserted","seq":{seq},"chatID":"!c1","ids":["!c1"]}}"#
                ))
                .await
                .unwrap();
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
        release_first.notify_one();

        wait_inbox(&mut inbox_rx, |s| {
            assert_ne!(s.total_unread, 99, "stale get_chat response leaked");
            s.total_unread == 5
        })
        .await;
        assert_eq!(inbox_rx.borrow().chats[0].title, "Alice Fresh");
        assert_eq!(
            inbox_rx.borrow().chats[0]
                .preview
                .as_deref()
                .and_then(|m| m.text.as_deref()),
            Some("last msg")
        );
        assert_eq!(get_chat_calls.load(Ordering::SeqCst), 2);

        let mut chat_rx = store.open_chat(ChatId::new("!c1")).await.unwrap();
        wait_chat(&mut chat_rx, |c| !c.loading && c.messages.len() == 1).await;
        store.close_chat(ChatId::new("!c1")).await;
        let reopened_rx = store.open_chat(ChatId::new("!c1")).await.unwrap();
        assert!(!reopened_rx.borrow().loading);
        assert_eq!(reopened_rx.borrow().messages.len(), 1);

        drop(ws_push_tx);
        store.shutdown().await;
        server.abort();
    }

    #[tokio::test]
    async fn driver_resyncs_on_gap_and_rolls_back_failed_reaction() {
        let list_chats_calls = Arc::new(AtomicUsize::new(0));
        let msg_calls = Arc::new(AtomicUsize::new(0));
        let ws_ready = Arc::new(Notify::new());
        let (ws_push_tx, ws_push_rx) = mpsc::channel::<String>(16);

        let list_srv = Arc::clone(&list_chats_calls);
        let msg_srv = Arc::clone(&msg_calls);
        let (addr, server) = spawn_mock_server(ws_push_rx, Arc::clone(&ws_ready), move |method, target| {
            let list_calls = Arc::clone(&list_srv);
            let msg_calls = Arc::clone(&msg_srv);
            async move {
                if target.starts_with("/v1/chats/search") {
                    let unread = if list_calls.load(Ordering::SeqCst) <= 1 { 3 } else { 1 };
                    let body = format!(
                        r#"{{"items":[{}],"hasMore":false,"oldestCursor":null,"newestCursor":null}}"#,
                        chat_json("!c1", "Alice", unread, false)
                    );
                    ("200 OK", body)
                } else if target.starts_with("/v1/chats?") || target == "/v1/chats" {
                    let n = list_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let unread = if n == 1 { 3 } else { 1 };
                    let body = format!(
                        r#"{{"items":[{}],"hasMore":false,"oldestCursor":null,"newestCursor":null}}"#,
                        chat_json("!c1", "Alice", unread, true)
                    );
                    ("200 OK", body)
                } else if method == "POST" && target == "/v1/chats/!c1/read" {
                    ("200 OK", chat_json("!c1", "Alice", 0, false))
                } else if method == "POST" && target == "/v1/chats/!c1/messages/m1/reactions" {
                    (
                        "500 Internal Server Error",
                        r#"{"code":"INTERNAL","message":"boom"}"#.to_owned(),
                    )
                } else if target == "/v1/chats/!c1/messages/m1" {
                    (
                        "200 OK",
                        r#"{"id":"m1","chatID":"!c1","accountID":"acc","senderID":"@a","timestamp":"2026-12-08T12:00:00Z","sortKey":"10","type":"TEXT","text":"hello","reactions":[]}"#.to_owned(),
                    )
                } else {
                    let n = msg_calls.fetch_add(1, Ordering::SeqCst) + 1;
                    let text = if n == 1 { "hello" } else { "after-resync" };
                    let body = format!(
                        r#"{{"items":[{{"id":"m1","chatID":"!c1","accountID":"acc","senderID":"@a","timestamp":"2026-12-08T12:00:00Z","sortKey":"10","type":"TEXT","text":"{text}","reactions":[]}}],"hasMore":false,"oldestCursor":null,"newestCursor":null}}"#
                    );
                    ("200 OK", body)
                }
            }
        })
        .await;

        let (_client_tx, client_rx) = watch::channel(Some(client_for(addr)));
        let store = Store::spawn(client_rx);
        let mut inbox_rx = store.inbox();

        wait_inbox(&mut inbox_rx, |s| !s.syncing && s.total_unread == 3).await;
        ws_ready.notified().await;

        let mut chat_rx = store.open_chat(ChatId::new("!c1")).await.unwrap();
        wait_chat(&mut chat_rx, |c| !c.loading && c.messages.len() == 1).await;

        let err = store
            .add_reaction(ChatId::new("!c1"), MessageId::new("m1"), "🔥")
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Api { .. }));
        assert!(chat_rx.borrow().messages[0].reactions.is_empty());

        store.mark_read(ChatId::new("!c1"), None).await.unwrap();
        assert_eq!(inbox_rx.borrow().total_unread, 0);

        ws_push_tx
            .send(r#"{"type":"app.state.updated","seq":1,"appState":{"state":"ready"}}"#.to_owned())
            .await
            .unwrap();
        ws_push_tx
            .send(r#"{"type":"app.state.updated","seq":3,"appState":{"state":"ready"}}"#.to_owned())
            .await
            .unwrap();

        wait_chat(&mut chat_rx, |c| {
            c.messages.first().and_then(|m| m.text.as_deref()) == Some("after-resync")
        })
        .await;
        assert!(list_chats_calls.load(Ordering::SeqCst) >= 2);

        drop(ws_push_tx);
        store.shutdown().await;
        server.abort();
    }
}
