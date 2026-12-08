use serde::Deserialize;
use url::Url;

use crate::error::{Error, Result};

const FEED_URL: &str = "https://api.beeper.com/desktop/update-feed.json";
const BUNDLE_ID: &str = "com.automattic.beeper.server";

/// The newest stable build in the feed.
#[derive(Debug, Clone, Deserialize)]
pub struct Release {
    pub version: String,
    /// A zip with a `beeper-server` executable inside.
    pub url: String,
    /// Base64 SHA-512 of the zip.
    pub sha512: String,
    #[serde(default)]
    download_size: Option<String>,
}

impl Release {
    pub fn download_size(&self) -> Option<u64> {
        self.download_size.as_deref()?.parse().ok()
    }
}

pub async fn latest_release(http: &reqwest::Client) -> Result<Release> {
    let query = [
        ("bundleID", BUNDLE_ID),
        ("platform", "darwin"),
        ("channel", "stable"),
        ("arch", arch()?),
    ];
    let url = Url::parse_with_params(FEED_URL, &query)?;
    let release: Release = http
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    check_version(&release.version)?;
    check_artifact(&release.url)?;
    Ok(release)
}

fn arch() -> Result<&'static str> {
    match std::env::consts::ARCH {
        "aarch64" => Ok("arm64"),
        "x86_64" => Ok("x64"),
        other => Err(Error::UnsupportedArch(other)),
    }
}

/// Ensures `version` is safe to use as a single directory name under `versions/`.
pub(crate) fn check_version(version: &str) -> Result<()> {
    let valid = !version.is_empty()
        && version != "."
        && version != ".."
        && version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if valid {
        Ok(())
    } else {
        Err(Error::Feed(format!("invalid version {version:?}")))
    }
}

/// Refuse anything that isn't an HTTPS stable Beeper Server build.
fn check_artifact(url: &str) -> Result<()> {
    let url = Url::parse(url)?;
    if url.scheme() != "https" {
        return Err(Error::Feed(format!("{url} must use https")));
    }
    let name = url
        .path_segments()
        .and_then(Iterator::last)
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !name.starts_with("beeper-server-") {
        return Err(Error::Feed(format!("{name} is not a Beeper Server build")));
    }
    if name.contains("nightly") {
        return Err(Error::Feed(format!("{name} is not a stable build")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_https_stable_server_builds() {
        let stable = "https://x.beeper.com/builds/beeper-server-4.3.386-macos-arm64.zip";
        let http = "http://x.beeper.com/builds/beeper-server-4.3.386-macos-arm64.zip";
        let nightly = "https://x.beeper.com/builds/beeper-server-4.3.404-nightly-macos-arm64.zip";
        let desktop = "https://x.beeper.com/builds/Beeper-4.3.386.dmg";
        assert!(check_artifact(stable).is_ok());
        assert!(check_artifact(http).is_err());
        assert!(check_artifact(nightly).is_err());
        assert!(check_artifact(desktop).is_err());
    }

    #[test]
    fn rejects_unsafe_versions() {
        assert!(check_version("4.3.386").is_ok());
        assert!(check_version("").is_err());
        assert!(check_version(".").is_err());
        assert!(check_version("..").is_err());
        assert!(check_version("../4.3.386").is_err());
        assert!(check_version("4.3/386").is_err());
    }
}
