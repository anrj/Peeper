use reqwest::StatusCode;
use serde::Deserialize;
use tokio_tungstenite::tungstenite;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("beeper server unreachable at {url}")]
    Unreachable {
        url: String,
        #[source]
        source: reqwest::Error,
    },

    #[error("unauthorized: {message}")]
    Unauthorized { message: String },

    /// Any other non-2xx response.
    #[error("beeper API error {status} ({code}): {message}")]
    Api {
        status: StatusCode,
        code: String,
        message: String,
    },

    #[error("a bearer token is required for this call")]
    MissingToken,

    #[error("not connected to Beeper Server")]
    NotConnected,

    #[error("WebSocket closed")]
    WebSocketClosed,

    #[error("timed out connecting to the WebSocket")]
    WebSocketTimeout,

    #[error("invalid URL")]
    InvalidUrl(#[from] url::ParseError),

    #[error("HTTP request failed")]
    Http(#[from] reqwest::Error),

    #[error("unexpected JSON from the server")]
    Json(#[from] serde_json::Error),

    #[error("WebSocket error")]
    WebSocket(#[from] Box<tungstenite::Error>),

    #[error("token is not a valid header value")]
    InvalidHeader(#[from] tungstenite::http::header::InvalidHeaderValue),
}

impl Error {
    /// Builds an error from a non-2xx response, using the API's `{ code, message }` body when present.
    pub(crate) fn from_response(status: StatusCode, body: &str) -> Self {
        #[derive(Deserialize)]
        struct Body {
            code: String,
            message: String,
        }

        let (code, message) = match serde_json::from_str::<Body>(body) {
            Ok(body) => (body.code, body.message),
            Err(_) => (status.as_str().to_owned(), body.trim().to_owned()),
        };

        match status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Self::Unauthorized { message },
            _ => Self::Api {
                status,
                code,
                message,
            },
        }
    }
}
