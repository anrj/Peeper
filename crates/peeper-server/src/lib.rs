//! Installs and runs Peeper's own Beeper Server (macOS only).
//!
//! - [`ensure_installed`]: reuse the Server Peeper downloaded before, or
//!   download it from Beeper's update feed.
//! - [`ServerProcess`]: run it as a child of Peeper, on a port Peeper picks.
//! - [`ServerSupervisor`]: keep it running across crashes with backoff, and
//!   stop it cleanly on quit.
//! - [`stored_token`]: the account token the Server saved at sign-in.

mod error;
mod feed;
mod install;
mod process;
mod supervisor;
mod token;

use std::path::PathBuf;

pub use error::{Error, Result};
pub use feed::{Release, latest_release};
pub use install::{Installed, ensure_installed, find_installed, install};
pub use process::ServerProcess;
pub use supervisor::{ServerState, ServerSupervisor};
pub use token::stored_token;

/// Where Peeper keeps the Server: its binaries, data, log and pid file.
#[derive(Debug, Clone)]
pub struct Paths {
    pub root: PathBuf,
}

impl Paths {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// `~/Library/Application Support/Peeper/beeper-server`
    pub fn default_location() -> Result<Self> {
        let home = std::env::var_os("HOME").ok_or(Error::NoHome)?;
        Ok(Self::new(
            PathBuf::from(home).join("Library/Application Support/Peeper/beeper-server"),
        ))
    }

    /// The Server's `--data-dir`: its database and session.
    pub fn data_dir(&self) -> PathBuf {
        self.root.join("data")
    }

    pub fn log_file(&self) -> PathBuf {
        self.root.join("server.log")
    }

    fn record(&self) -> PathBuf {
        self.root.join("installed.json")
    }

    fn versions(&self) -> PathBuf {
        self.root.join("versions")
    }

    fn pid_file(&self) -> PathBuf {
        self.root.join("server.pid")
    }
}
