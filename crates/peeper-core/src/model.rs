//! JSON types used by Peeper for the Beeper Client API.
//!
//! Unknown fields are ignored, so new API fields won't break deserialization.
//! See `api/beeper-client-api.json` for the full reference.
//!
//! Conventions:
//! - `Option<T>` fields may be missing or `null`.
//! - Flags use `#[serde(default)]`: a missing flag means `false`.
//! - Lists use `null_as_default` (below): missing or `null` means empty.
//! - Chat and message IDs are typed: [`ChatId`], [`MessageId`], [`SortKey`].

use crate::ids::{ChatId, MessageId, MessageKey, SortKey};
use crate::secret::Secret;
use serde::{Deserialize, Deserializer, Serialize};

/// Treats an explicit `null` like a missing field.
///
/// The spec says lists such as `mentions` are never `null`, but Beeper Server
/// does send `"mentions": null`, and one bad field would fail a whole page.
fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Default + Deserialize<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

// Discovery: GET /v1/info

#[derive(Debug, Clone, Deserialize)]
pub struct ServerInfo {
    pub app: AppInfo,
    pub server: ServerStatus,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppInfo {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerStatus {
    pub status: String,
    pub base_url: String,
    pub remote_access: bool,
}

// Accounts: GET /v1/accounts

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    #[serde(rename = "accountID")]
    pub account_id: String,
    pub network: Option<String>,
    pub user: User,
    pub status: AccountStatus,
    pub status_text: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    Connected,
    Connecting,
    Backfilling,
    ConnectionRequired,
    ReconnectRequired,
    AttentionRequired,
    Disconnected,
    Disabled,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct User {
    pub id: String,
    pub username: Option<String>,
    pub phone_number: Option<String>,
    pub email: Option<String>,
    pub full_name: Option<String>,
    #[serde(rename = "imgURL")]
    pub img_url: Option<String>,
    #[serde(default)]
    pub is_self: bool,
}

// Pagination

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    Before,
    After,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    pub items: Vec<T>,
    #[serde(default)]
    pub has_more: bool,
    pub oldest_cursor: Option<String>,
    pub newest_cursor: Option<String>,
}

/// Query string for `GET /v1/chats`. `None` fields are left out.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ChatsQuery {
    pub cursor: Option<String>,
    pub direction: Option<Direction>,
    pub limit: Option<u32>,
}

/// Inbox filter for `GET /v1/chats/search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum InboxFilter {
    Primary,
    LowPriority,
    Archive,
}

/// Query string for `GET /v1/chats/search`. `None` fields are left out.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatSearchQuery {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direction: Option<Direction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inbox: Option<InboxFilter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unread_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_muted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
}

/// Query string for `GET /v1/chats/{chatID}/messages`. `None` fields are left out.
#[derive(Debug, Clone, Default, Serialize)]
pub struct MessagesQuery {
    pub cursor: Option<String>,
    pub direction: Option<Direction>,
}

// Chats

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatType {
    Single,
    Group,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(clippy::struct_excessive_bools, reason = "mirrors the API's flags")]
pub struct Chat {
    pub id: ChatId,
    #[serde(rename = "accountID")]
    pub account_id: String,
    pub network: String,
    pub title: String,
    #[serde(rename = "type")]
    pub chat_type: ChatType,
    pub participants: Participants,
    #[serde(rename = "imgURL")]
    pub img_url: Option<String>,
    pub last_activity: Option<String>,
    pub unread_count: u64,
    #[serde(default)]
    pub unread_mentions_count: u64,
    pub last_read_message_sort_key: Option<SortKey>,
    #[serde(default)]
    pub is_archived: bool,
    #[serde(default)]
    pub is_marked_unread: bool,
    #[serde(default)]
    pub is_muted: bool,
    #[serde(default)]
    pub is_pinned: bool,
    #[serde(default)]
    pub is_low_priority: bool,
    #[serde(default)]
    pub is_read_only: bool,
    /// Latest message. Only included in chat list responses.
    pub preview: Option<Box<Message>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Participants {
    #[serde(default, deserialize_with = "null_as_default")]
    pub items: Vec<User>,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub total: u64,
}

// Messages

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MessageType {
    Text,
    Notice,
    Image,
    Video,
    Voice,
    Audio,
    File,
    Sticker,
    Location,
    Reaction,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(clippy::struct_excessive_bools, reason = "mirrors the API's flags")]
pub struct Message {
    /// For API paths only; store [`Message::key`] instead.
    pub id: MessageId,
    #[serde(rename = "chatID")]
    pub chat_id: ChatId,
    #[serde(rename = "accountID")]
    pub account_id: String,
    #[serde(rename = "senderID")]
    pub sender_id: String,
    pub sender_name: Option<String>,
    pub timestamp: String,
    pub sort_key: SortKey,
    #[serde(rename = "type")]
    pub message_type: Option<MessageType>,
    pub text: Option<String>,
    pub edited_timestamp: Option<String>,
    /// The message this one replies to.
    #[serde(rename = "linkedMessageID")]
    pub linked_message_id: Option<MessageId>,
    pub send_status: Option<SendStatus>,
    #[serde(default)]
    pub is_sender: bool,
    #[serde(default)]
    pub is_unread: bool,
    #[serde(default)]
    pub is_deleted: bool,
    #[serde(default)]
    pub is_hidden: bool,
    #[serde(default, deserialize_with = "null_as_default")]
    pub attachments: Vec<Attachment>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub reactions: Vec<Reaction>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub mentions: Vec<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub links: Vec<LinkPreview>,
}

impl Message {
    /// This message's stable identity.
    pub fn key(&self) -> MessageKey {
        MessageKey {
            chat_id: self.chat_id.clone(),
            sort_key: self.sort_key.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AttachmentType {
    Img,
    Video,
    Audio,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Attachment {
    #[serde(rename = "type")]
    pub attachment_type: AttachmentType,
    /// `mxc://` or `localmxc://` URL; fetch it with [`crate::BeeperClient::fetch_asset`].
    #[serde(rename = "srcURL")]
    pub src_url: Option<String>,
    pub mime_type: Option<String>,
    pub file_name: Option<String>,
    pub file_size: Option<u64>,
    pub size: Option<Dimensions>,
    pub duration: Option<f64>,
    pub poster_img: Option<String>,
    #[serde(default)]
    pub is_gif: bool,
    #[serde(default)]
    pub is_sticker: bool,
    #[serde(default)]
    pub is_voice_note: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Dimensions {
    pub width: Option<f64>,
    pub height: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reaction {
    pub id: String,
    pub reaction_key: String,
    #[serde(rename = "participantID")]
    pub participant_id: String,
    /// Custom reaction image, for networks that support them.
    #[serde(rename = "imgURL")]
    pub img_url: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinkPreview {
    pub url: String,
    pub title: String,
    pub summary: Option<String>,
    pub img: Option<String>,
    pub favicon: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SendStatusKind {
    Success,
    Pending,
    FailRetriable,
    FailPermanent,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SendStatus {
    pub status: SendStatusKind,
    pub reason: Option<String>,
}

/// Response of `POST /v1/chats/{chatID}/messages`.
///
/// The real message arrives later as `message.upserted`.
#[derive(Debug, Clone, Deserialize)]
pub struct SentMessage {
    #[serde(rename = "chatID")]
    pub chat_id: ChatId,
    #[serde(rename = "pendingMessageID")]
    pub pending_message_id: String,
}

// Setup and device verification: /v1/app/setup/*

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SetupState {
    NeedsLogin,
    Initializing,
    NeedsCrossSigningSetup,
    NeedsVerification,
    NeedsSecrets,
    NeedsFirstSync,
    Ready,
    #[serde(other)]
    Unknown,
}

/// `GET /v1/app/setup`, and the `session` part of other setup responses.
#[derive(Debug, Clone, Deserialize)]
pub struct AppState {
    pub state: SetupState,
    /// Present once signed in.
    pub matrix: Option<MatrixIdentity>,
    pub verification: Option<Verification>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MatrixIdentity {
    #[serde(rename = "userID")]
    pub user_id: String,
    #[serde(rename = "deviceID")]
    pub device_id: String,
    pub homeserver: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetupStart {
    #[serde(rename = "setupRequestID")]
    pub setup_request_id: String,
    pub sign_in_methods: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum SignInResult {
    SignedIn {
        matrix: Credentials,
        session: Box<AppState>,
    },

    RegistrationRequired {
        #[serde(rename = "registrationRequired")]
        registration_required: bool,
    },
}

/// The full Beeper account token.
#[derive(Debug, Clone, Deserialize)]
pub struct Credentials {
    #[serde(flatten)]
    pub identity: MatrixIdentity,
    #[serde(rename = "accessToken")]
    pub access_token: Secret,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationState {
    Requested,
    Ready,
    SasReady,
    QrScanned,
    Done,
    Cancelled,
    Error,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationDirection {
    Incoming,
    Outgoing,
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Verification {
    pub id: String,
    pub state: VerificationState,
    /// `Incoming` when another device started it; accept those with `setup_verification_accept`.
    pub direction: Option<VerificationDirection>,
    /// What can be done next, e.g. `"sas.confirm"`.
    #[serde(default, deserialize_with = "null_as_default")]
    pub available_actions: Vec<String>,
    pub other_device: Option<OtherDevice>,
    /// Present once both sides are comparing emojis (`SasReady`).
    pub sas: Option<Sas>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OtherDevice {
    pub id: String,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Sas {
    /// The emojis to compare, as one string, e.g. `"🌙🏆🔨👓🔥✏🐎"`.
    pub emojis: String,
    /// The same check as digits, e.g. `"3671-5229-4416"`.
    pub decimals: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct VerificationUpdate {
    pub verification: Option<Verification>,
    pub session: AppState,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct VerificationList {
    pub items: Vec<Verification>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_chat_page_with_preview() {
        let page: Page<Chat> = serde_json::from_str(
            r#"{
                "items": [{
                    "id": "!whatsapp_1:local.localhost",
                    "accountID": "local-whatsapp_1",
                    "network": "WhatsApp",
                    "title": "Alice",
                    "type": "single",
                    "participants": {
                        "items": [{ "id": "@alice:local.localhost", "fullName": "Alice" }],
                        "hasMore": false,
                        "total": 1
                    },
                    "unreadCount": 2,
                    "isPinned": true,
                    "draft": null,
                    "imgURL": null,
                    "preview": {
                        "id": "167",
                        "chatID": "!whatsapp_1:local.localhost",
                        "accountID": "local-whatsapp_1",
                        "senderID": "@alice:local.localhost",
                        "timestamp": "2026-05-05T20:11:54.000Z",
                        "sortKey": "455171049999",
                        "type": "TEXT",
                        "text": "hello"
                    }
                }],
                "hasMore": true,
                "oldestCursor": "c_old"
            }"#,
        )
        .unwrap();

        assert!(page.has_more);
        let chat = &page.items[0];
        assert_eq!(chat.chat_type, ChatType::Single);
        assert_eq!(chat.unread_count, 2);
        assert!(chat.is_pinned && !chat.is_muted);
        assert_eq!(
            chat.preview.as_ref().unwrap().key(),
            MessageKey {
                chat_id: ChatId::new("!whatsapp_1:local.localhost"),
                sort_key: SortKey::new("455171049999"),
            }
        );
    }

    /// Regression: Beeper Server 4.3.386 sends `"mentions": null`.
    #[test]
    fn null_lists_decode_as_empty() {
        let msg: Message = serde_json::from_str(
            r#"{
                "id": "1", "chatID": "!c", "accountID": "a", "senderID": "@u",
                "timestamp": "2026-12-06T21:38:00.000Z", "sortKey": "9001",
                "mentions": null, "reactions": null
            }"#,
        )
        .unwrap();
        assert!(msg.mentions.is_empty() && msg.reactions.is_empty());
    }

    #[test]
    fn decodes_sign_in_result_and_unknown_enum_values() {
        let result: SignInResult = serde_json::from_str(
            r#"{
                "matrix": {
                    "userID": "@user:beeper.com",
                    "deviceID": "DEV1",
                    "accessToken": "syt_secret",
                    "homeserver": "https://matrix.beeper.com"
                },
                "session": { "state": "needs-verification", "e2ee": { "verified": false } }
            }"#,
        )
        .unwrap();
        let SignInResult::SignedIn { matrix, session } = result else {
            panic!("expected SignedIn");
        };
        assert_eq!(matrix.identity.device_id, "DEV1");
        assert_eq!(matrix.access_token.expose(), "syt_secret");
        assert!(!format!("{matrix:?}").contains("syt_secret"));
        assert_eq!(session.state, SetupState::NeedsVerification);

        let status: AccountStatus = serde_json::from_str(r#""future_status""#).unwrap();
        assert_eq!(status, AccountStatus::Unknown);
    }
}
