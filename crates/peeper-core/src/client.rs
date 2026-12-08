use crate::error::{Error, Result};
use crate::ids::{ChatId, MessageId};
use crate::model::{
    Account, Chat, ChatSearchQuery, ChatsQuery, Message, MessagesQuery, Page, SentMessage,
    ServerInfo,
};
use crate::secret::Secret;
use reqwest::{Method, RequestBuilder, Response};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Duration;
use url::Url;

pub const DEFAULT_DESKTOP_URL: &str = "http://127.0.0.1:23373";
pub const DEFAULT_SERVER_URL: &str = "http://127.0.0.1:23380";

/// Typed client for the Beeper Client API (`/v1/*`).
///
/// Behaves the same against Beeper Server and Beeper Desktop; only the
/// base URL and token differ. Cloning is cheap: clones share one connection pool.
#[derive(Debug, Clone)]
pub struct BeeperClient {
    http: reqwest::Client,
    base_url: Url,
    token: Option<Secret>,
}

impl BeeperClient {
    /// `token` can be `None` for `info()` and the sign-in steps of setup.
    pub fn new(base_url: &str, token: Option<Secret>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()?;

        Ok(Self {
            http,
            base_url: Url::parse(base_url)?,
            token,
        })
    }

    /// A copy of this client using `token`, e.g. after signing in.
    #[must_use]
    pub fn with_token(&self, token: Secret) -> Self {
        Self {
            token: Some(token),
            ..self.clone()
        }
    }

    pub fn token(&self) -> Option<&Secret> {
        self.token.as_ref()
    }

    /// `ws://…/v1/ws` (or `wss://` when the base URL is `https://`).
    pub fn ws_url(&self) -> Result<Url> {
        let mut url = self.url(&["ws"])?;
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .expect("switching http(s) to ws(s) is always allowed");
        Ok(url)
    }

    /// `GET /v1/info`: version and status. Needs no token, so it doubles as a health check.
    pub async fn info(&self) -> Result<ServerInfo> {
        self.get(&["info"]).await
    }

    /// `POST /oauth/introspect`: whether this server accepts the client's token.
    pub async fn token_accepted(&self) -> Result<bool> {
        #[derive(Deserialize)]
        struct Introspection {
            active: bool,
        }
        let token = self.token.as_ref().ok_or(Error::MissingToken)?;
        let mut url = self.base_url.clone();
        url.set_path("oauth/introspect");
        let request = self.http.post(url).form(&[("token", token.expose())]);
        let introspection: Introspection = self.json(request).await?;
        Ok(introspection.active)
    }

    /// `GET /v1/accounts`: the connected chat networks.
    pub async fn accounts(&self) -> Result<Vec<Account>> {
        self.get(&["accounts"]).await
    }

    /// `GET /v1/chats`: the unified inbox, newest activity first.
    pub async fn list_chats(&self, query: &ChatsQuery) -> Result<Page<Chat>> {
        self.json(self.request(Method::GET, &["chats"])?.query(query))
            .await
    }

    /// `GET /v1/chats/search`: filtered chat list (e.g. primary unread chats).
    pub async fn search_chats(&self, query: &ChatSearchQuery) -> Result<Page<Chat>> {
        self.json(
            self.request(Method::GET, &["chats", "search"])?
                .query(query),
        )
        .await
    }

    /// `GET /v1/chats/{chatID}`
    pub async fn get_chat(&self, chat: &ChatId) -> Result<Chat> {
        self.get(&["chats", chat.as_str()]).await
    }

    /// `POST /v1/chats/{chatID}/archive`
    pub async fn set_archived(&self, chat: &ChatId, archived: bool) -> Result<()> {
        let body = json!({ "archived": archived });
        self.post_ignoring_body(&["chats", chat.as_str(), "archive"], &body)
            .await
    }

    /// `POST /v1/chats/{chatID}/read`: up to `message`, or everything when `None`.
    pub async fn mark_read(&self, chat: &ChatId, message: Option<&MessageId>) -> Result<Chat> {
        let body = UpToMessage::new(message);
        self.post(&["chats", chat.as_str(), "read"], &body).await
    }

    /// `POST /v1/chats/{chatID}/unread`: from `message`, or the whole chat when `None`.
    pub async fn mark_unread(&self, chat: &ChatId, message: Option<&MessageId>) -> Result<Chat> {
        let body = UpToMessage::new(message);
        self.post(&["chats", chat.as_str(), "unread"], &body).await
    }

    /// `GET /v1/chats/{chatID}/messages`: newest first.
    pub async fn list_messages(
        &self,
        chat: &ChatId,
        query: &MessagesQuery,
    ) -> Result<Page<Message>> {
        let request = self.request(Method::GET, &["chats", chat.as_str(), "messages"])?;
        self.json(request.query(query)).await
    }

    /// `GET /v1/chats/{chatID}/messages/{messageID}`
    pub async fn get_message(&self, chat: &ChatId, message: &MessageId) -> Result<Message> {
        self.get(&["chats", chat.as_str(), "messages", message.as_str()])
            .await
    }

    /// `POST /v1/chats/{chatID}/messages`
    ///
    /// Returns a pending ID right away; the sent message arrives as a
    /// `message.upserted` event.
    pub async fn send_message(
        &self,
        chat: &ChatId,
        text: &str,
        reply_to: Option<&MessageId>,
    ) -> Result<SentMessage> {
        #[derive(Serialize)]
        struct Body<'a> {
            text: &'a str,
            #[serde(rename = "replyToMessageID", skip_serializing_if = "Option::is_none")]
            reply_to: Option<&'a str>,
        }

        let body = Body {
            text,
            reply_to: reply_to.map(MessageId::as_str),
        };
        self.post(&["chats", chat.as_str(), "messages"], &body)
            .await
    }

    /// `POST /v1/chats/{chatID}/messages/{messageID}/reactions`
    pub async fn add_reaction(&self, chat: &ChatId, message: &MessageId, key: &str) -> Result<()> {
        let body = json!({ "reactionKey": key });
        let path = [
            "chats",
            chat.as_str(),
            "messages",
            message.as_str(),
            "reactions",
        ];
        self.post_ignoring_body(&path, &body).await
    }

    /// `DELETE /v1/chats/{chatID}/messages/{messageID}/reactions/{reactionKey}`
    pub async fn remove_reaction(
        &self,
        chat: &ChatId,
        message: &MessageId,
        key: &str,
    ) -> Result<()> {
        let path = [
            "chats",
            chat.as_str(),
            "messages",
            message.as_str(),
            "reactions",
            key,
        ];
        self.send(self.request(Method::DELETE, &path)?).await?;
        Ok(())
    }

    /// `GET /v1/assets/serve?url=…`: the bytes of an `mxc://` / `localmxc://` attachment.
    ///
    /// Always fetch media this way: the `file://` paths from `assets/download`
    /// point into the server's own data folder.
    pub async fn fetch_asset(&self, mxc_url: &str) -> Result<Vec<u8>> {
        let request = self.request(Method::GET, &["assets", "serve"])?;
        let response = self.send(request.query(&[("url", mxc_url)])).await?;
        Ok(response.bytes().await?.to_vec())
    }

    /// `base_url` + `/v1/` + `path`. Each part is percent-encoded, so chat IDs
    /// like `!abc:beeper.local` can be passed as they are.
    fn url(&self, path: &[&str]) -> Result<Url> {
        let mut url = self.base_url.clone();
        url.path_segments_mut()
            .map_err(|()| url::ParseError::RelativeUrlWithCannotBeABaseBase)?
            .clear()
            .push("v1")
            .extend(path);
        Ok(url)
    }

    /// Starts a request to `/v1/{path}`, with the bearer token if there is one.
    pub(crate) fn request(&self, method: Method, path: &[&str]) -> Result<RequestBuilder> {
        let request = self.http.request(method, self.url(path)?);
        Ok(match &self.token {
            Some(token) => request.bearer_auth(token.expose()),
            None => request,
        })
    }

    pub(crate) async fn get<T: DeserializeOwned>(&self, path: &[&str]) -> Result<T> {
        self.json(self.request(Method::GET, path)?).await
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        path: &[&str],
        body: &impl Serialize,
    ) -> Result<T> {
        self.json(self.request(Method::POST, path)?.json(body))
            .await
    }

    /// For endpoints that answer `204 No Content`, or whose answer we don't need.
    pub(crate) async fn post_ignoring_body(
        &self,
        path: &[&str],
        body: &impl Serialize,
    ) -> Result<()> {
        self.send(self.request(Method::POST, path)?.json(body))
            .await?;
        Ok(())
    }

    /// Sends the request and decodes a JSON response.
    ///
    /// Decodes with `serde_json` instead of `Response::json` so a bad field
    /// shows up as a [`Error::Json`] with its line and column.
    pub(crate) async fn json<T: DeserializeOwned>(&self, request: RequestBuilder) -> Result<T> {
        let bytes = self.send(request).await?.bytes().await?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Sends the request and turns failures into [`Error`]s.
    async fn send(&self, request: RequestBuilder) -> Result<Response> {
        let response = request.send().await.map_err(|err| {
            if err.is_connect() {
                Error::Unreachable {
                    url: self.base_url.to_string(),
                    source: err,
                }
            } else {
                Error::Http(err)
            }
        })?;

        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        // If the body can't be read, the status alone still explains the error.
        let body = response.text().await.unwrap_or_default();
        Err(Error::from_response(status, &body))
    }
}

/// Body for `read` / `unread`: `{}` or `{ "messageID": … }`.
#[derive(Serialize)]
struct UpToMessage<'a> {
    #[serde(rename = "messageID", skip_serializing_if = "Option::is_none")]
    message_id: Option<&'a str>,
}

impl<'a> UpToMessage<'a> {
    fn new(message: Option<&'a MessageId>) -> Self {
        Self {
            message_id: message.map(MessageId::as_str),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Direction;

    fn client() -> BeeperClient {
        BeeperClient::new(DEFAULT_SERVER_URL, Some(Secret::new("tok"))).unwrap()
    }

    #[test]
    fn builds_paths_queries_and_ws_url() {
        let client = client();

        let messages = client
            .request(Method::GET, &["chats", "!room:beeper.local", "messages"])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            messages.url().as_str(),
            "http://127.0.0.1:23380/v1/chats/!room:beeper.local/messages"
        );
        assert_eq!(messages.headers()["authorization"], "Bearer tok");

        // `None` fields are left out of the query string.
        let query = ChatsQuery {
            direction: Some(Direction::Before),
            limit: Some(25),
            ..Default::default()
        };
        let chats = client
            .request(Method::GET, &["chats"])
            .unwrap()
            .query(&query)
            .build()
            .unwrap();
        assert_eq!(chats.url().query(), Some("direction=before&limit=25"));

        assert_eq!(
            client.ws_url().unwrap().as_str(),
            "ws://127.0.0.1:23380/v1/ws"
        );

        let search_query = ChatSearchQuery {
            inbox: Some(crate::model::InboxFilter::Primary),
            unread_only: Some(true),
            include_muted: Some(false),
            limit: Some(200),
            ..Default::default()
        };
        let search = client
            .request(Method::GET, &["chats", "search"])
            .unwrap()
            .query(&search_query)
            .build()
            .unwrap();
        assert_eq!(
            search.url().as_str(),
            "http://127.0.0.1:23380/v1/chats/search?inbox=primary&unreadOnly=true&includeMuted=false&limit=200"
        );
    }

    #[test]
    fn debug_output_hides_the_token() {
        let client = client().with_token(Secret::new("syt_secret"));
        let printed = format!("{client:?}");
        assert!(printed.contains("[redacted]") && !printed.contains("syt_secret"));
    }

    #[test]
    fn read_body_omits_missing_message_id() {
        let message = MessageId::new("42");
        let none = serde_json::to_string(&UpToMessage::new(None)).unwrap();
        let some = serde_json::to_string(&UpToMessage::new(Some(&message))).unwrap();
        assert_eq!(none, "{}");
        assert_eq!(some, r#"{"messageID":"42"}"#);
    }
}
