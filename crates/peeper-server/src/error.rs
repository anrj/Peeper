pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("HTTP request failed")]
    Http(#[from] reqwest::Error),

    #[error("I/O error")]
    Io(#[from] std::io::Error),

    #[error("unexpected JSON")]
    Json(#[from] serde_json::Error),

    #[error("reading the Server's database failed")]
    Sqlite(#[from] rusqlite::Error),

    #[error("invalid URL")]
    Url(#[from] url::ParseError),

    #[error("$HOME is not set")]
    NoHome,

    #[error("unsupported CPU architecture {0}")]
    UnsupportedArch(&'static str),

    #[error("bad update feed: {0}")]
    Feed(String),

    #[error("download checksum mismatch (expected {expected}, got {actual})")]
    ChecksumMismatch { expected: String, actual: String },

    #[error("unzipping the Server failed ({0})")]
    Extract(String),

    #[error("no beeper-server executable in {0}")]
    MissingExecutable(std::path::PathBuf),

    /// Not signed by Automattic: never run it.
    #[error("{0} is not a Beeper Server signed by Automattic")]
    BadSignature(std::path::PathBuf),

    #[error("Beeper Server exited before it was ready ({0}); see the log")]
    ExitedEarly(String),

    #[error("Beeper Server did not get ready in time; see the log")]
    StartTimeout,

    #[error("Beeper Server start was cancelled")]
    Cancelled,
}
