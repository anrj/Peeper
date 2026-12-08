use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::events::{ChangedIds, ChangedMessages, WsEvent};
use crate::ids::{ChatId, MessageId, SortKey};
use crate::live::ConnectionState;
use crate::model::{AppState, Chat, Message, Page, Reaction, SentMessage, SetupState};

/// Default number of recently opened chats kept in memory.
pub const DEFAULT_MAX_CACHED_CHATS: usize = 15;

/// Default maximum number of messages retained for a closed cached chat.
pub const DEFAULT_CLOSED_CHAT_MESSAGE_CAP: usize = 100;

/// Tunable limits for [`StoreState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheConfig {
    /// Maximum number of chats kept in the in-memory message cache (LRU).
    /// Currently open chats are never evicted.
    pub max_cached_chats: usize,
    /// Maximum number of newest messages kept when a chat is closed.
    pub closed_chat_message_cap: usize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_cached_chats: DEFAULT_MAX_CACHED_CHATS,
            closed_chat_message_cap: DEFAULT_CLOSED_CHAT_MESSAGE_CAP,
        }
    }
}

/// Read-only snapshot of the inbox, published to UI observers on every change.
#[derive(Debug, Clone)]
pub struct InboxSnapshot {
    /// Loaded chats sorted pinned-first, then newest `last_activity` first.
    pub chats: Vec<Arc<Chat>>,
    /// Total unread message count across primary, non-archived, non-muted,
    /// non-low-priority chats. Chats with `unread_count == 0` contribute `0`
    /// even when `is_marked_unread` is `true`.
    pub total_unread: u64,
    /// Whether older inbox pages can be loaded via `load_more_chats`.
    pub has_more: bool,
    /// Current WebSocket connection state.
    pub connection: ConnectionState,
    /// Latest setup/session state from `/v1/ws`, if received.
    pub app_state: Option<AppState>,
    /// `true` while an initial load or full resync is running.
    pub syncing: bool,
    /// Last non-fatal sync error, cleared on the next successful sync.
    pub last_error: Option<String>,
}

impl Default for InboxSnapshot {
    fn default() -> Self {
        Self {
            chats: Vec::new(),
            total_unread: 0,
            has_more: false,
            connection: ConnectionState::Idle,
            app_state: None,
            syncing: false,
            last_error: None,
        }
    }
}

/// An outgoing message waiting for confirmation via `message.upserted`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingMessage {
    /// Local nonce assigned before `POST /messages` returns.
    pub local_id: u64,
    /// Server-assigned `pendingMessageID`, populated once `POST /messages` succeeds.
    pub pending_id: Option<String>,
    pub chat_id: ChatId,
    pub text: String,
    pub reply_to: Option<MessageId>,
    /// Populated if `POST /messages` failed.
    pub failed: Option<String>,
}

/// Read-only snapshot of a single chat's messages, published to observers.
#[derive(Debug, Clone)]
pub struct ChatSnapshot {
    pub chat_id: ChatId,
    /// Messages ordered oldest-to-newest by [`SortKey`].
    pub messages: Vec<Arc<Message>>,
    /// Outgoing messages not yet confirmed by the server.
    pub pending: Vec<PendingMessage>,
    /// Whether older messages can be fetched via `load_older_messages`.
    pub has_more: bool,
    /// `true` while initial messages or an older page are being fetched.
    pub loading: bool,
    /// Last non-fatal error for this chat, cleared on the next successful load.
    pub last_error: Option<String>,
}

impl ChatSnapshot {
    pub(crate) fn empty(chat_id: ChatId, loading: bool) -> Self {
        Self {
            chat_id,
            messages: Vec::new(),
            pending: Vec::new(),
            has_more: false,
            loading,
            last_error: None,
        }
    }
}

/// Side effects requested by [`StoreState`] after applying an event.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct StateEffects {
    /// Inbox snapshot changed and should be published.
    pub inbox_changed: bool,
    /// A full resync should run (e.g. server transitioned from `Initializing` to `Ready`).
    pub resync_needed: bool,
    /// Chats whose [`ChatSnapshot`] changed and should be published.
    pub changed_chats: Vec<ChatId>,
    /// Chats that need a follow-up `get_chat` call (e.g. `chat.upserted`).
    pub fetch_chats: Vec<ChatId>,
    /// Open chats that need a `list_messages` refresh (e.g. unresolved `message.deleted`).
    pub refetch_messages: Vec<ChatId>,
}

#[derive(Debug, Default, Clone)]
struct PageCursor {
    oldest: Option<String>,
    has_more: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoadState {
    Unloaded,
    LoadingInitial,
    LoadingOlder,
    Loaded,
}

impl LoadState {
    fn is_loading(self) -> bool {
        matches!(self, Self::LoadingInitial | Self::LoadingOlder)
    }

    fn is_loaded(self) -> bool {
        matches!(self, Self::Loaded | Self::LoadingOlder)
    }
}

#[derive(Debug)]
struct CachedChat {
    messages: BTreeMap<SortKey, Arc<Message>>,
    pending: Vec<PendingMessage>,
    cursor: PageCursor,
    /// Cursor from the latest initial load (used if older messages are trimmed on close).
    first_page: PageCursor,
    load_state: LoadState,
    last_error: Option<String>,
    is_open: bool,
    last_touched: u64,
}

impl CachedChat {
    fn new(touch: u64, is_open: bool) -> Self {
        Self {
            messages: BTreeMap::new(),
            pending: Vec::new(),
            cursor: PageCursor::default(),
            first_page: PageCursor::default(),
            load_state: LoadState::Unloaded,
            last_error: None,
            is_open,
            last_touched: touch,
        }
    }

    fn snapshot(&self, chat_id: &ChatId) -> ChatSnapshot {
        ChatSnapshot {
            chat_id: chat_id.clone(),
            messages: self.messages.values().cloned().collect(),
            pending: self.pending.clone(),
            has_more: self.cursor.has_more,
            loading: self.load_state.is_loading(),
            last_error: self.last_error.clone(),
        }
    }
}

/// Pure in-memory state machine for the inbox, unread badge, and message cache.
#[derive(Debug)]
pub(crate) struct StoreState {
    config: CacheConfig,
    chats: HashMap<ChatId, Arc<Chat>>,
    /// Badge-eligible unread counts keyed by chat ID.
    unread_counts: HashMap<ChatId, u64>,
    chats_oldest_cursor: Option<String>,
    chats_has_more: bool,
    connection: ConnectionState,
    app_state: Option<AppState>,
    syncing: bool,
    last_error: Option<String>,
    chat_caches: HashMap<ChatId, CachedChat>,
    touch_seq: u64,
    next_local_id: u64,
}

impl StoreState {
    pub(crate) fn new(config: CacheConfig) -> Self {
        Self {
            config,
            chats: HashMap::new(),
            unread_counts: HashMap::new(),
            chats_oldest_cursor: None,
            chats_has_more: false,
            connection: ConnectionState::Idle,
            app_state: None,
            syncing: false,
            last_error: None,
            chat_caches: HashMap::new(),
            touch_seq: 0,
            next_local_id: 1,
        }
    }

    pub(crate) fn inbox_snapshot(&self) -> InboxSnapshot {
        let mut chats: Vec<Arc<Chat>> = self.chats.values().cloned().collect();
        chats.sort_by(|a, b| compare_chats(a, b));
        let total_unread = self
            .unread_counts
            .values()
            .copied()
            .fold(0u64, u64::saturating_add);
        InboxSnapshot {
            chats,
            total_unread,
            has_more: self.chats_has_more,
            connection: self.connection.clone(),
            app_state: self.app_state.clone(),
            syncing: self.syncing,
            last_error: self.last_error.clone(),
        }
    }

    pub(crate) fn chat_snapshot(&self, chat_id: &ChatId) -> ChatSnapshot {
        match self.chat_caches.get(chat_id) {
            Some(cache) => cache.snapshot(chat_id),
            None => ChatSnapshot::empty(chat_id.clone(), false),
        }
    }

    pub(crate) fn chats_oldest_cursor(&self) -> Option<String> {
        self.chats_oldest_cursor.clone()
    }

    pub(crate) fn is_chat_open(&self, chat_id: &ChatId) -> bool {
        self.chat_caches.get(chat_id).is_some_and(|c| c.is_open)
    }

    pub(crate) fn set_connection(&mut self, connection: ConnectionState) -> bool {
        if self.connection == connection {
            return false;
        }
        self.connection = connection;
        true
    }

    pub(crate) fn set_syncing(&mut self, syncing: bool) -> bool {
        if self.syncing == syncing {
            return false;
        }
        self.syncing = syncing;
        true
    }

    pub(crate) fn set_inbox_error(&mut self, error: Option<String>) -> bool {
        if self.last_error == error {
            return false;
        }
        self.last_error = error;
        true
    }

    /// Clears all cached data (used when the active client becomes `None`, e.g. signed out).
    pub(crate) fn reset(&mut self) -> Vec<ChatId> {
        self.chats.clear();
        self.unread_counts.clear();
        self.chats_oldest_cursor = None;
        self.chats_has_more = false;
        self.app_state = None;
        self.syncing = false;
        self.last_error = None;

        let open_ids: Vec<ChatId> = self
            .chat_caches
            .iter()
            .filter(|(_, c)| c.is_open)
            .map(|(id, _)| id.clone())
            .collect();
        self.chat_caches.retain(|_, c| c.is_open);
        for cache in self.chat_caches.values_mut() {
            cache.messages.clear();
            cache.pending.clear();
            cache.cursor = PageCursor::default();
            cache.first_page = PageCursor::default();
            cache.load_state = LoadState::Unloaded;
            cache.last_error = None;
        }
        open_ids
    }

    /// Applies a full inbox resync (`list_chats` first page + all primary unread chats).
    ///
    /// Closed cached chats are evicted so they cannot serve stale history after
    /// being disconnected; open chats are returned so the driver refetches them.
    pub(crate) fn apply_resync(
        &mut self,
        inbox_page: Page<Chat>,
        unread_chats: Vec<Chat>,
    ) -> Vec<ChatId> {
        let mut next_chats = HashMap::with_capacity(inbox_page.items.len());
        let mut next_unread = HashMap::new();

        for chat in inbox_page.items {
            update_unread_map(&mut next_unread, &chat);
            next_chats.insert(chat.id.clone(), Arc::new(chat));
        }

        // Unread search covers primary unread chats that may sit beyond the first inbox page.
        for chat in unread_chats {
            update_unread_map(&mut next_unread, &chat);
        }

        self.chats = next_chats;
        self.unread_counts = next_unread;
        self.chats_oldest_cursor = inbox_page.oldest_cursor;
        self.chats_has_more = inbox_page.has_more;
        self.syncing = false;
        self.last_error = None;

        // Drop closed caches so reopening after a disconnect fetches fresh history.
        self.chat_caches.retain(|_, cache| cache.is_open);
        let mut open_to_refetch = Vec::new();
        for (chat_id, cache) in &mut self.chat_caches {
            cache.load_state = LoadState::LoadingInitial;
            cache.last_error = None;
            open_to_refetch.push(chat_id.clone());
        }
        open_to_refetch
    }

    /// Appends an older page of inbox chats from `load_more_chats`.
    pub(crate) fn apply_chats_page(&mut self, page: Page<Chat>) {
        for chat in page.items {
            self.upsert_chat(chat);
        }
        self.chats_oldest_cursor = page.oldest_cursor;
        self.chats_has_more = page.has_more;
    }

    /// Inserts or replaces a single chat (e.g. from `get_chat`, `mark_read`, `mark_unread`).
    ///
    /// Preserves the existing `preview` when the incoming `Chat` omits it,
    /// because `GET /v1/chats/{chatID}` does not include `preview`.
    pub(crate) fn upsert_chat(&mut self, mut chat: Chat) {
        if chat.preview.is_none()
            && let Some(existing) = self.chats.get(&chat.id)
        {
            chat.preview.clone_from(&existing.preview);
        }
        update_unread_map(&mut self.unread_counts, &chat);
        self.chats.insert(chat.id.clone(), Arc::new(chat));
    }

    /// Optimistically marks an entire chat read before the HTTP call completes.
    ///
    /// Returns the previous `Chat` so the caller can restore it if the request fails.
    pub(crate) fn apply_optimistic_mark_read(&mut self, chat_id: &ChatId) -> Option<Arc<Chat>> {
        let prev = self.chats.get(chat_id).cloned();
        if let Some(existing) = &prev {
            let mut updated = (**existing).clone();
            updated.unread_count = 0;
            updated.unread_mentions_count = 0;
            updated.is_marked_unread = false;
            self.chats.insert(chat_id.clone(), Arc::new(updated));
        }
        self.unread_counts.remove(chat_id);
        prev
    }

    /// Restores a chat after a failed optimistic `mark_read`.
    pub(crate) fn restore_chat(&mut self, chat: Arc<Chat>) {
        update_unread_map(&mut self.unread_counts, &chat);
        self.chats.insert(chat.id.clone(), chat);
    }

    /// Marks `chat_id` as open and touches its LRU timestamp.
    ///
    /// Returns `true` if the driver should fetch initial messages for this chat.
    pub(crate) fn open_chat(&mut self, chat_id: &ChatId) -> bool {
        let touch = self.next_touch();
        let entry = self
            .chat_caches
            .entry(chat_id.clone())
            .or_insert_with(|| CachedChat::new(touch, true));
        entry.is_open = true;
        entry.last_touched = touch;
        let should_fetch = !entry.load_state.is_loaded() && !entry.load_state.is_loading();
        if should_fetch {
            entry.load_state = LoadState::LoadingInitial;
            entry.last_error = None;
        }
        self.evict_lru();
        should_fetch
    }

    /// Marks `chat_id` as closed, trims its cached messages to the closed cap,
    /// and evicts excess closed chats if over capacity.
    pub(crate) fn close_chat(&mut self, chat_id: &ChatId) {
        let touch = self.next_touch();
        if let Some(cache) = self.chat_caches.get_mut(chat_id) {
            cache.is_open = false;
            cache.last_touched = touch;
            trim_closed_messages(cache, self.config.closed_chat_message_cap);
        }
        self.evict_lru();
    }

    /// Marks `chat_id` as loading older messages and returns its pagination cursor.
    /// Returns `None` if already loading, no more pages exist, or there is no cursor.
    pub(crate) fn begin_load_older(&mut self, chat_id: &ChatId) -> Option<String> {
        let cache = self.chat_caches.get_mut(chat_id)?;
        if cache.load_state.is_loading() || !cache.cursor.has_more {
            return None;
        }
        let cursor = cache.cursor.oldest.clone()?;
        cache.load_state = LoadState::LoadingOlder;
        cache.last_error = None;
        Some(cursor)
    }

    /// Applies the initial (or resync) page of messages for a chat.
    pub(crate) fn apply_initial_messages(&mut self, chat_id: &ChatId, page: Page<Message>) {
        let touch = self.next_touch();
        let cache = self
            .chat_caches
            .entry(chat_id.clone())
            .or_insert_with(|| CachedChat::new(touch, false));
        cache.last_touched = touch;

        // Replace messages on initial/resync load so deleted messages cannot linger.
        cache.messages.clear();
        for msg in page.items {
            reconcile_pending(&mut cache.pending, &msg);
            cache.messages.insert(msg.sort_key.clone(), Arc::new(msg));
        }

        let page_cursor = PageCursor {
            oldest: page.oldest_cursor,
            has_more: page.has_more,
        };
        cache.first_page = page_cursor.clone();
        cache.cursor = page_cursor;
        cache.load_state = LoadState::Loaded;
        cache.last_error = None;

        if !cache.is_open {
            trim_closed_messages(cache, self.config.closed_chat_message_cap);
        }
        self.evict_lru();
    }

    /// Appends an older page of messages (from scrolling up).
    pub(crate) fn apply_older_messages(&mut self, chat_id: &ChatId, page: Page<Message>) {
        let Some(cache) = self.chat_caches.get_mut(chat_id) else {
            return;
        };
        for msg in page.items {
            cache.messages.insert(msg.sort_key.clone(), Arc::new(msg));
        }
        cache.cursor = PageCursor {
            oldest: page.oldest_cursor,
            has_more: page.has_more,
        };
        cache.load_state = LoadState::Loaded;
        cache.last_error = None;
    }

    /// Records a message fetch error on a chat.
    pub(crate) fn apply_chat_load_error(&mut self, chat_id: &ChatId, error: String) {
        if let Some(cache) = self.chat_caches.get_mut(chat_id) {
            cache.load_state = match cache.load_state {
                LoadState::LoadingInitial | LoadState::Unloaded => LoadState::Unloaded,
                LoadState::LoadingOlder | LoadState::Loaded => LoadState::Loaded,
            };
            cache.last_error = Some(error);
        }
    }

    /// Inserts a single refreshed message (e.g. rollback after failed reaction).
    pub(crate) fn upsert_single_message(&mut self, msg: Message) -> bool {
        let Some(cache) = self.chat_caches.get_mut(&msg.chat_id) else {
            return false;
        };
        cache.messages.insert(msg.sort_key.clone(), Arc::new(msg));
        true
    }

    /// Begins an optimistic outgoing message send and returns its `local_id`.
    pub(crate) fn begin_send(
        &mut self,
        chat_id: &ChatId,
        text: String,
        reply_to: Option<MessageId>,
    ) -> u64 {
        let local_id = self.next_local_id;
        self.next_local_id = self.next_local_id.wrapping_add(1);
        let touch = self.next_touch();
        let cache = self
            .chat_caches
            .entry(chat_id.clone())
            .or_insert_with(|| CachedChat::new(touch, false));
        cache.pending.push(PendingMessage {
            local_id,
            pending_id: None,
            chat_id: chat_id.clone(),
            text,
            reply_to,
            failed: None,
        });
        local_id
    }

    /// Records the `SentMessage` response from `POST /messages`.
    ///
    /// If the matching `message.upserted` already arrived before the HTTP
    /// response returned, the pending entry is removed right away.
    pub(crate) fn finish_send_ok(&mut self, local_id: u64, sent: &SentMessage) -> bool {
        let Some(cache) = self.chat_caches.get_mut(&sent.chat_id) else {
            return false;
        };
        let Some(pos) = cache.pending.iter().position(|p| p.local_id == local_id) else {
            return false;
        };
        let already_arrived = cache
            .messages
            .values()
            .any(|m| m.id.as_str() == sent.pending_message_id);
        if already_arrived {
            cache.pending.remove(pos);
        } else {
            cache.pending[pos].pending_id = Some(sent.pending_message_id.clone());
        }
        true
    }

    /// Marks an outgoing message as failed.
    pub(crate) fn finish_send_err(&mut self, chat_id: &ChatId, local_id: u64, err: String) -> bool {
        let Some(cache) = self.chat_caches.get_mut(chat_id) else {
            return false;
        };
        let Some(pending) = cache.pending.iter_mut().find(|p| p.local_id == local_id) else {
            return false;
        };
        pending.failed = Some(err);
        true
    }

    /// Optimistically adds a reaction if the self participant ID for `chat_id` is known.
    ///
    /// Returns the previous `Arc<Message>` so the caller can roll back on HTTP error.
    pub(crate) fn apply_optimistic_add_reaction(
        &mut self,
        chat_id: &ChatId,
        message_id: &MessageId,
        key: &str,
    ) -> Option<Arc<Message>> {
        let self_id = self.self_participant_id(chat_id)?;
        let cache = self.chat_caches.get_mut(chat_id)?;
        let (sort_key, prev) = find_message_by_id(&cache.messages, message_id)?;

        let already_present = prev
            .reactions
            .iter()
            .any(|r| r.participant_id == self_id && r.reaction_key == key);
        if already_present {
            return None;
        }

        let mut updated = (*prev).clone();
        updated.reactions.push(Reaction {
            id: format!("pending:{key}"),
            reaction_key: key.to_owned(),
            participant_id: self_id,
            img_url: None,
        });
        cache.messages.insert(sort_key, Arc::new(updated));
        Some(prev)
    }

    /// Optimistically removes the user's reaction if the self participant ID is known.
    ///
    /// Returns the previous `Arc<Message>` so the caller can roll back on HTTP error.
    pub(crate) fn apply_optimistic_remove_reaction(
        &mut self,
        chat_id: &ChatId,
        message_id: &MessageId,
        key: &str,
    ) -> Option<Arc<Message>> {
        let self_id = self.self_participant_id(chat_id)?;
        let cache = self.chat_caches.get_mut(chat_id)?;
        let (sort_key, prev) = find_message_by_id(&cache.messages, message_id)?;

        let before_len = prev.reactions.len();
        let mut updated = (*prev).clone();
        updated
            .reactions
            .retain(|r| !(r.participant_id == self_id && r.reaction_key == key));
        if updated.reactions.len() == before_len {
            return None;
        }

        cache.messages.insert(sort_key, Arc::new(updated));
        Some(prev)
    }

    /// Restores a single message snapshot after a failed optimistic reaction.
    pub(crate) fn restore_message(&mut self, msg: Arc<Message>) -> bool {
        let Some(cache) = self.chat_caches.get_mut(&msg.chat_id) else {
            return false;
        };
        cache.messages.insert(msg.sort_key.clone(), msg);
        true
    }

    /// Applies one decoded `/v1/ws` event and returns any side effects needed.
    pub(crate) fn apply_ws_event(&mut self, event: WsEvent) -> StateEffects {
        let mut effects = StateEffects::default();
        match event {
            WsEvent::ChatUpserted(change) => {
                push_chat_upserts(&change, &mut effects);
            }
            WsEvent::ChatDeleted(change) => {
                self.handle_chat_deleted(&change, &mut effects);
            }
            WsEvent::MessageUpserted(change) => {
                self.handle_message_upserted(change, &mut effects);
            }
            WsEvent::MessageDeleted(change) => {
                self.handle_message_deleted(&change, &mut effects);
            }
            WsEvent::AppStateUpdated { app_state } => {
                let was_ready = self
                    .app_state
                    .as_ref()
                    .is_some_and(|prev| prev.state == SetupState::Ready);
                let is_ready = app_state.state == SetupState::Ready;
                let had_prior = self.app_state.is_some();
                self.app_state = Some(app_state);
                effects.inbox_changed = true;
                // Cold startup goes Initializing -> Ready (and first-run goes
                // NeedsFirstSync -> Ready); initial resync may have run before
                // chats were loaded, so resync on transitioning into Ready.
                if !was_ready
                    && is_ready
                    && (had_prior || (!self.syncing && self.chats.is_empty()))
                {
                    effects.resync_needed = true;
                }
            }
            WsEvent::Ready {}
            | WsEvent::SubscriptionsUpdated {}
            | WsEvent::VerificationUpdated { .. }
            | WsEvent::VerificationRemoved {}
            | WsEvent::Error { .. }
            | WsEvent::Unknown => {}
        }
        effects
    }

    fn handle_chat_deleted(&mut self, change: &ChangedIds, effects: &mut StateEffects) {
        let ids: Vec<ChatId> = if change.ids.is_empty() {
            vec![change.chat_id.clone()]
        } else {
            change
                .ids
                .iter()
                .map(|id| ChatId::new(id.as_str()))
                .collect()
        };

        for id in ids {
            let removed_chat = self.chats.remove(&id).is_some();
            let removed_unread = self.unread_counts.remove(&id).is_some();
            if removed_chat || removed_unread {
                effects.inbox_changed = true;
            }
            if let Some(cache) = self.chat_caches.get_mut(&id) {
                if cache.is_open {
                    cache.messages.clear();
                    cache.pending.clear();
                    cache.cursor = PageCursor::default();
                    effects.changed_chats.push(id);
                } else {
                    self.chat_caches.remove(&id);
                }
            }
        }
    }

    fn handle_message_upserted(&mut self, change: ChangedMessages, effects: &mut StateEffects) {
        let chat_id = change.chat_id;

        // Keep the inbox preview and last_activity fresh even when the chat is not cached.
        if let Some(existing_chat) = self.chats.get(&chat_id) {
            let mut latest_msg: Option<&Message> = None;
            for msg in &change.entries {
                if msg.is_hidden || msg.is_deleted {
                    continue;
                }
                let is_newer = latest_msg.is_none_or(|cur| msg.sort_key >= cur.sort_key);
                if is_newer {
                    latest_msg = Some(msg);
                }
            }
            if let Some(msg) = latest_msg {
                let replaces_preview = existing_chat
                    .preview
                    .as_deref()
                    .is_none_or(|cur| msg.sort_key >= cur.sort_key);
                if replaces_preview {
                    let mut updated = (**existing_chat).clone();
                    updated.preview = Some(Box::new(msg.clone()));
                    if updated
                        .last_activity
                        .as_deref()
                        .is_none_or(|cur| msg.timestamp.as_str() >= cur)
                    {
                        updated.last_activity = Some(msg.timestamp.clone());
                    }
                    self.chats.insert(chat_id.clone(), Arc::new(updated));
                    effects.inbox_changed = true;
                }
            }
        }

        if let Some(cache) = self.chat_caches.get_mut(&chat_id) {
            for msg in change.entries {
                reconcile_pending(&mut cache.pending, &msg);
                cache.messages.insert(msg.sort_key.clone(), Arc::new(msg));
            }
            if !cache.is_open {
                trim_closed_messages(cache, self.config.closed_chat_message_cap);
            }
            if cache.is_open {
                effects.changed_chats.push(chat_id);
            }
        }
    }

    fn handle_message_deleted(&mut self, change: &ChangedIds, effects: &mut StateEffects) {
        let chat_id = &change.chat_id;

        // If the deleted message is our current preview, request a chat refresh.
        if let Some(chat) = self.chats.get(chat_id)
            && let Some(preview) = &chat.preview
            && change.ids.iter().any(|id| id == preview.id.as_str())
        {
            effects.fetch_chats.push(chat_id.clone());
        }

        let Some(cache) = self.chat_caches.get_mut(chat_id) else {
            return;
        };

        let mut removed_any = false;
        let mut unresolved = false;
        for deleted_id in &change.ids {
            if let Some((sort_key, _)) = find_message_by_str(&cache.messages, deleted_id) {
                cache.messages.remove(&sort_key);
                removed_any = true;
            } else {
                // `ids` can contain Matrix event IDs (`$…`) that don't match `Message::id`.
                unresolved = true;
            }
        }

        if cache.is_open {
            if removed_any {
                effects.changed_chats.push(chat_id.clone());
            }
            if unresolved {
                effects.refetch_messages.push(chat_id.clone());
            }
        } else if unresolved {
            // Closed cache may still hold a deleted message; drop it so next open fetches fresh.
            self.chat_caches.remove(chat_id);
        }
    }

    fn self_participant_id(&self, chat_id: &ChatId) -> Option<String> {
        let chat = self.chats.get(chat_id)?;
        chat.participants
            .items
            .iter()
            .find(|u| u.is_self)
            .map(|u| u.id.clone())
    }

    fn next_touch(&mut self) -> u64 {
        self.touch_seq = self.touch_seq.wrapping_add(1);
        self.touch_seq
    }

    fn evict_lru(&mut self) {
        while self.chat_caches.len() > self.config.max_cached_chats {
            let victim = self
                .chat_caches
                .iter()
                .filter(|(_, cache)| !cache.is_open)
                .min_by_key(|(_, cache)| cache.last_touched)
                .map(|(id, _)| id.clone());
            match victim {
                Some(id) => {
                    self.chat_caches.remove(&id);
                }
                // All cached chats are currently open; never evict an open chat.
                None => break,
            }
        }
    }
}

/// Returns the badge-eligible unread count for a chat.
///
/// Archived, low-priority, and muted chats do not count, and `unread_count == 0`
/// contributes nothing even if `is_marked_unread` is set.
pub(crate) fn badge_unread_count(chat: &Chat) -> Option<u64> {
    if !chat.is_archived && !chat.is_low_priority && !chat.is_muted && chat.unread_count > 0 {
        Some(chat.unread_count)
    } else {
        None
    }
}

fn update_unread_map(map: &mut HashMap<ChatId, u64>, chat: &Chat) {
    match badge_unread_count(chat) {
        Some(count) => {
            map.insert(chat.id.clone(), count);
        }
        None => {
            map.remove(&chat.id);
        }
    }
}

fn compare_chats(a: &Chat, b: &Chat) -> std::cmp::Ordering {
    b.is_pinned
        .cmp(&a.is_pinned)
        .then_with(|| b.last_activity.cmp(&a.last_activity))
        .then_with(|| a.id.cmp(&b.id))
}

fn push_chat_upserts(change: &ChangedIds, effects: &mut StateEffects) {
    if change.ids.is_empty() {
        effects.fetch_chats.push(change.chat_id.clone());
    } else {
        for id in &change.ids {
            effects.fetch_chats.push(ChatId::new(id.as_str()));
        }
    }
}

fn trim_closed_messages(cache: &mut CachedChat, cap: usize) {
    if cache.messages.len() <= cap {
        return;
    }
    let to_drop = cache.messages.len() - cap;
    for _ in 0..to_drop {
        cache.messages.pop_first();
    }
    // We trimmed older pages, so restore the first-page cursor for future scrolling.
    if cache.first_page.oldest.is_some() {
        cache.cursor.oldest.clone_from(&cache.first_page.oldest);
        cache.cursor.has_more = cache.first_page.has_more || to_drop > 0;
    } else {
        cache.cursor.has_more = true;
    }
}

fn find_message_by_id(
    messages: &BTreeMap<SortKey, Arc<Message>>,
    id: &MessageId,
) -> Option<(SortKey, Arc<Message>)> {
    find_message_by_str(messages, id.as_str())
}

fn find_message_by_str(
    messages: &BTreeMap<SortKey, Arc<Message>>,
    id: &str,
) -> Option<(SortKey, Arc<Message>)> {
    messages
        .iter()
        .find(|(_, msg)| msg.id.as_str() == id)
        .map(|(k, v)| (k.clone(), Arc::clone(v)))
}

fn reconcile_pending(pending: &mut Vec<PendingMessage>, msg: &Message) {
    if pending.is_empty() {
        return;
    }

    // 1. Exact match by server `pendingMessageID`.
    if let Some(pos) = pending
        .iter()
        .position(|p| p.pending_id.as_deref() == Some(msg.id.as_str()))
    {
        pending.remove(pos);
        return;
    }

    // 2. Fallback match when WS arrives before POST returns or uses a distinct local ID.
    if msg.is_sender
        && let Some(pos) = pending.iter().position(|p| {
            p.failed.is_none()
                && msg.text.as_deref() == Some(p.text.as_str())
                && p.reply_to == msg.linked_message_id
        })
    {
        pending.remove(pos);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ChatType, Participants, User};

    fn make_chat(id: &str, title: &str, last_activity: &str, unread_count: u64) -> Chat {
        Chat {
            id: ChatId::new(id),
            account_id: "acc".to_owned(),
            network: "WhatsApp".to_owned(),
            title: title.to_owned(),
            chat_type: ChatType::Single,
            participants: Participants {
                items: vec![
                    User {
                        id: "@me:beeper.local".to_owned(),
                        username: None,
                        phone_number: None,
                        email: None,
                        full_name: Some("Me".to_owned()),
                        img_url: None,
                        is_self: true,
                    },
                    User {
                        id: "@alice:beeper.local".to_owned(),
                        username: None,
                        phone_number: None,
                        email: None,
                        full_name: Some("Alice".to_owned()),
                        img_url: None,
                        is_self: false,
                    },
                ],
                has_more: false,
                total: 2,
            },
            img_url: None,
            last_activity: Some(last_activity.to_owned()),
            unread_count,
            unread_mentions_count: 0,
            last_read_message_sort_key: None,
            is_archived: false,
            is_marked_unread: false,
            is_muted: false,
            is_pinned: false,
            is_low_priority: false,
            is_read_only: false,
            preview: None,
        }
    }

    fn make_message(chat_id: &str, id: &str, sort_key: &str, text: &str) -> Message {
        Message {
            id: MessageId::new(id),
            chat_id: ChatId::new(chat_id),
            account_id: "acc".to_owned(),
            sender_id: "@alice:beeper.local".to_owned(),
            sender_name: Some("Alice".to_owned()),
            timestamp: "2026-12-08T12:00:00.000Z".to_owned(),
            sort_key: SortKey::new(sort_key),
            message_type: None,
            text: Some(text.to_owned()),
            edited_timestamp: None,
            linked_message_id: None,
            send_status: None,
            is_sender: false,
            is_unread: false,
            is_deleted: false,
            is_hidden: false,
            attachments: Vec::new(),
            reactions: Vec::new(),
            mentions: Vec::new(),
            links: Vec::new(),
        }
    }

    #[test]
    fn badge_excludes_muted_low_priority_archived_and_zero_marked_unread() {
        let mut state = StoreState::new(CacheConfig::default());

        let primary = make_chat("!primary", "Primary", "2026-12-08T12:00:00Z", 3);

        let mut muted = make_chat("!muted", "Muted", "2026-12-08T11:00:00Z", 5);
        muted.is_muted = true;

        let mut low_prio = make_chat("!low", "Low", "2026-12-08T10:00:00Z", 7);
        low_prio.is_low_priority = true;

        let mut archived = make_chat("!arch", "Archived", "2026-12-08T09:00:00Z", 9);
        archived.is_archived = true;

        let mut marked_unread = make_chat("!marked", "Marked", "2026-12-08T08:00:00Z", 0);
        marked_unread.is_marked_unread = true;

        // Unread primary chat that lives beyond page 1 of inbox.
        let off_page = make_chat("!offpage", "OffPage", "2026-12-07T01:00:00Z", 2);

        state.apply_resync(
            Page {
                items: vec![primary, muted, low_prio, archived, marked_unread],
                has_more: true,
                oldest_cursor: Some("c1".to_owned()),
                newest_cursor: None,
            },
            vec![off_page],
        );

        let snap = state.inbox_snapshot();
        assert_eq!(snap.total_unread, 5); // 3 (primary) + 2 (off_page)
        assert!(snap.has_more);
    }

    #[test]
    fn inbox_sorts_pinned_first_then_last_activity_descending() {
        let mut state = StoreState::new(CacheConfig::default());

        let older = make_chat("!older", "Older", "2026-12-08T10:00:00Z", 0);
        let newer = make_chat("!newer", "Newer", "2026-12-08T12:00:00Z", 0);
        let mut pinned = make_chat("!pinned", "Pinned", "2026-12-08T09:00:00Z", 0);
        pinned.is_pinned = true;

        state.apply_resync(
            Page {
                items: vec![older, newer, pinned],
                has_more: false,
                oldest_cursor: None,
                newest_cursor: None,
            },
            Vec::new(),
        );

        let snap = state.inbox_snapshot();
        let ids: Vec<&str> = snap.chats.iter().map(|c| c.id.as_str()).collect();
        assert_eq!(ids, ["!pinned", "!newer", "!older"]);
    }

    #[test]
    fn upsert_chat_preserves_preview_when_get_chat_omits_it() {
        let mut state = StoreState::new(CacheConfig::default());

        let mut chat = make_chat("!c1", "Alice", "2026-12-08T10:00:00Z", 1);
        chat.preview = Some(Box::new(make_message("!c1", "10", "100", "hey there")));
        state.upsert_chat(chat);

        // Simulated `GET /v1/chats/!c1` response: no `preview`, updated unread count.
        let refreshed = make_chat("!c1", "Alice", "2026-12-08T10:00:00Z", 0);
        state.upsert_chat(refreshed);

        let snap = state.inbox_snapshot();
        assert_eq!(snap.total_unread, 0);
        assert_eq!(
            snap.chats[0]
                .preview
                .as_deref()
                .and_then(|m| m.text.as_deref()),
            Some("hey there")
        );
    }

    #[test]
    fn replay_fixture_deduplicates_double_upserts_and_updates_preview() {
        const SESSION: &str = include_str!("../../tests/fixtures/ws-session.jsonl");
        let chat_id = ChatId::new("!chat:beeper.local");

        let mut state = StoreState::new(CacheConfig::default());
        state.upsert_chat(make_chat(
            chat_id.as_str(),
            "Discord",
            "2026-12-06T23:00:00Z",
            0,
        ));
        assert!(state.open_chat(&chat_id));

        let mut chat_fetches = 0usize;
        for line in SESSION.lines() {
            let event: WsEvent = serde_json::from_str(line).unwrap();
            let effects = state.apply_ws_event(event);
            chat_fetches += effects.fetch_chats.len();
        }

        // Three chat.upserted events in the fixture.
        assert_eq!(chat_fetches, 3);
        // AppStateUpdated was applied.
        assert!(state.inbox_snapshot().app_state.is_some());

        // Six message.upserted frames for 3 unique messages -> deduplicated & ordered.
        let chat_snap = state.chat_snapshot(&chat_id);
        let texts: Vec<&str> = chat_snap
            .messages
            .iter()
            .filter_map(|m| m.text.as_deref())
            .collect();
        assert_eq!(texts, ["message 34987", "message 34988", "message 34989"]);

        // Inbox preview updated to the latest message automatically.
        let inbox = state.inbox_snapshot();
        assert_eq!(
            inbox.chats[0]
                .preview
                .as_deref()
                .and_then(|m| m.text.as_deref()),
            Some("message 34989")
        );
    }

    #[test]
    fn lru_cache_reuses_closed_chats_evicts_oldest_and_invalidates_on_resync() {
        let mut state = StoreState::new(CacheConfig {
            max_cached_chats: 2,
            closed_chat_message_cap: 2,
        });

        let c1 = ChatId::new("!c1");
        let c2 = ChatId::new("!c2");
        let c3 = ChatId::new("!c3");

        // Open c1, load 3 messages, close -> trimmed to 2 newest, stays cached.
        assert!(state.open_chat(&c1));
        state.apply_initial_messages(
            &c1,
            Page {
                items: vec![
                    make_message("!c1", "1", "10", "m1"),
                    make_message("!c1", "2", "20", "m2"),
                    make_message("!c1", "3", "30", "m3"),
                ],
                has_more: false,
                oldest_cursor: None,
                newest_cursor: None,
            },
        );
        state.close_chat(&c1);
        assert_eq!(state.chat_snapshot(&c1).messages.len(), 2);
        assert_eq!(
            state.chat_snapshot(&c1).messages[0].text.as_deref(),
            Some("m2")
        );

        // Reopening c1 hits cache (returns false = no refetch needed).
        assert!(!state.open_chat(&c1));
        state.close_chat(&c1);

        // Open & close c2, then open c3 -> c1 (least recently used) is evicted.
        assert!(state.open_chat(&c2));
        state.apply_initial_messages(
            &c2,
            Page {
                items: vec![make_message("!c2", "1", "10", "a")],
                has_more: false,
                oldest_cursor: None,
                newest_cursor: None,
            },
        );
        state.close_chat(&c2);

        assert!(state.open_chat(&c3));
        assert!(state.chat_snapshot(&c1).messages.is_empty());
        assert_eq!(state.chat_snapshot(&c2).messages.len(), 1);

        // Resync drops closed c2 and asks to refetch open c3.
        let refetch = state.apply_resync(
            Page {
                items: Vec::new(),
                has_more: false,
                oldest_cursor: None,
                newest_cursor: None,
            },
            Vec::new(),
        );
        assert_eq!(refetch, vec![c3]);
        assert!(state.chat_snapshot(&c2).messages.is_empty());
    }

    #[test]
    fn optimistic_mark_read_and_restore_updates_badge() {
        let mut state = StoreState::new(CacheConfig::default());
        let c1 = ChatId::new("!c1");
        state.upsert_chat(make_chat("!c1", "Alice", "2026-12-08T12:00:00Z", 4));
        assert_eq!(state.inbox_snapshot().total_unread, 4);

        let prev = state.apply_optimistic_mark_read(&c1).unwrap();
        assert_eq!(state.inbox_snapshot().total_unread, 0);
        assert_eq!(state.inbox_snapshot().chats[0].unread_count, 0);

        state.restore_chat(prev);
        assert_eq!(state.inbox_snapshot().total_unread, 4);
    }

    #[test]
    fn optimistic_reactions_add_remove_and_reconcile() {
        let mut state = StoreState::new(CacheConfig::default());
        let c1 = ChatId::new("!c1");
        let m1_id = MessageId::new("100");

        state.upsert_chat(make_chat("!c1", "Alice", "2026-12-08T12:00:00Z", 0));
        assert!(state.open_chat(&c1));
        state.apply_initial_messages(
            &c1,
            Page {
                items: vec![make_message("!c1", "100", "1000", "hello")],
                has_more: false,
                oldest_cursor: None,
                newest_cursor: None,
            },
        );

        let prev = state
            .apply_optimistic_add_reaction(&c1, &m1_id, "👍")
            .unwrap();
        assert_eq!(state.chat_snapshot(&c1).messages[0].reactions.len(), 1);
        assert_eq!(
            state.chat_snapshot(&c1).messages[0].reactions[0].reaction_key,
            "👍"
        );

        // Removing optimistically removes it again.
        let prev_after_add = state
            .apply_optimistic_remove_reaction(&c1, &m1_id, "👍")
            .unwrap();
        assert!(state.chat_snapshot(&c1).messages[0].reactions.is_empty());

        // Rollback restores previous message.
        state.restore_message(prev_after_add);
        assert_eq!(state.chat_snapshot(&c1).messages[0].reactions.len(), 1);
        state.restore_message(prev);
        assert!(state.chat_snapshot(&c1).messages[0].reactions.is_empty());
    }

    #[test]
    fn pending_send_reconciles_by_pending_id_or_ws_first_race() {
        let mut state = StoreState::new(CacheConfig::default());
        let c1 = ChatId::new("!c1");
        assert!(state.open_chat(&c1));

        // Case 1: HTTP returns first, then WS confirms with pendingMessageID.
        let local1 = state.begin_send(&c1, "hi".to_owned(), None);
        assert_eq!(state.chat_snapshot(&c1).pending.len(), 1);
        state.finish_send_ok(
            local1,
            &SentMessage {
                chat_id: c1.clone(),
                pending_message_id: "501".to_owned(),
            },
        );
        assert_eq!(state.chat_snapshot(&c1).pending.len(), 1);

        let mut confirmed = make_message("!c1", "501", "5001", "hi");
        confirmed.is_sender = true;
        state.apply_ws_event(WsEvent::MessageUpserted(ChangedMessages {
            seq: 1,
            chat_id: c1.clone(),
            entries: vec![confirmed],
        }));
        assert_eq!(state.chat_snapshot(&c1).pending.len(), 0);
        assert_eq!(state.chat_snapshot(&c1).messages.len(), 1);

        // Case 2: WS arrives BEFORE HTTP returns.
        let local2 = state.begin_send(&c1, "second".to_owned(), None);
        let mut early = make_message("!c1", "502", "5002", "second");
        early.is_sender = true;
        state.apply_ws_event(WsEvent::MessageUpserted(ChangedMessages {
            seq: 2,
            chat_id: c1.clone(),
            entries: vec![early],
        }));
        assert_eq!(state.chat_snapshot(&c1).pending.len(), 0);
        // Late HTTP response is a harmless no-op.
        assert!(!state.finish_send_ok(
            local2,
            &SentMessage {
                chat_id: c1.clone(),
                pending_message_id: "502".to_owned(),
            },
        ));
        assert_eq!(state.chat_snapshot(&c1).messages.len(), 2);
    }

    #[test]
    fn transitioning_app_state_to_ready_requests_resync() {
        let mut state = StoreState::new(CacheConfig::default());

        let init = state.apply_ws_event(WsEvent::AppStateUpdated {
            app_state: AppState {
                state: SetupState::Initializing,
                matrix: None,
                verification: None,
            },
        });
        assert!(init.inbox_changed);
        assert!(!init.resync_needed);

        let ready = state.apply_ws_event(WsEvent::AppStateUpdated {
            app_state: AppState {
                state: SetupState::Ready,
                matrix: None,
                verification: None,
            },
        });
        assert!(ready.inbox_changed);
        assert!(ready.resync_needed);

        // Subsequent Ready updates do not trigger another resync.
        let ready_again = state.apply_ws_event(WsEvent::AppStateUpdated {
            app_state: AppState {
                state: SetupState::Ready,
                matrix: None,
                verification: None,
            },
        });
        assert!(!ready_again.resync_needed);
    }
}
