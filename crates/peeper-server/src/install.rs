use std::path::{Path, PathBuf};
use std::process::Stdio;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha512};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::Paths;
use crate::error::{Error, Result};
use crate::feed::{Release, check_version, latest_release};

/// Only Automattic's signed Server build passes.
const SIGNING_REQUIREMENT: &str = r#"identifier "com.automattic.beeper.server" and anchor apple generic and certificate leaf[subject.OU] = "PZYM8XX95Q""#;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Installed {
    pub version: String,
    pub executable: PathBuf,
}

/// An installed Server, or a fresh download of the newest stable build.
///
/// `progress` gets (bytes downloaded, total bytes) while downloading.
pub async fn ensure_installed(
    http: &reqwest::Client,
    paths: &Paths,
    progress: impl FnMut(u64, Option<u64>),
) -> Result<Installed> {
    if let Some(installed) = find_installed(paths).await {
        return Ok(installed);
    }
    let release = latest_release(http).await?;
    install(http, paths, &release, progress).await
}

/// The Server Peeper downloaded, if it still passes the signature check.
pub async fn find_installed(paths: &Paths) -> Option<Installed> {
    let installed = read_record(paths).await?;
    is_genuine(&installed.executable).await.then_some(installed)
}

/// Downloads `release`, checks it, and makes it Peeper's install.
pub async fn install(
    http: &reqwest::Client,
    paths: &Paths,
    release: &Release,
    progress: impl FnMut(u64, Option<u64>),
) -> Result<Installed> {
    check_version(&release.version)?;

    let versions = paths.versions();
    fs::create_dir_all(&versions).await?;

    let zip = versions.join(format!("{}.zip.part", release.version));
    let downloaded = download(http, release, &zip, progress).await;
    if let Err(err) = downloaded {
        let _ = fs::remove_file(&zip).await;
        return Err(err);
    }

    let staging = versions.join(format!(".{}.partial", release.version));
    let _ = fs::remove_dir_all(&staging).await;
    let unpacked = unpack(&zip, &staging).await;
    let _ = fs::remove_file(&zip).await;
    if let Err(err) = unpacked {
        let _ = fs::remove_dir_all(&staging).await;
        return Err(err);
    }

    let staged_exe = match find_executable(&staging) {
        Ok(exe) => exe,
        Err(err) => {
            let _ = fs::remove_dir_all(&staging).await;
            return Err(err);
        }
    };
    if !is_genuine(&staged_exe).await {
        let _ = fs::remove_dir_all(&staging).await;
        return Err(Error::BadSignature(staged_exe));
    }
    let rel = staged_exe
        .strip_prefix(&staging)
        .expect("search only returns paths under its root")
        .to_path_buf();

    let final_dir = versions.join(&release.version);
    let _ = fs::remove_dir_all(&final_dir).await;
    fs::rename(&staging, &final_dir).await?;
    let executable = final_dir.join(rel);

    let installed = Installed {
        version: release.version.clone(),
        executable,
    };
    write_record(paths, &installed).await?;
    remove_other_versions(&versions, &release.version).await;
    Ok(installed)
}

async fn download(
    http: &reqwest::Client,
    release: &Release,
    dest: &Path,
    mut progress: impl FnMut(u64, Option<u64>),
) -> Result<()> {
    let mut response = http.get(&release.url).send().await?.error_for_status()?;
    let total = response.content_length().or(release.download_size());
    let mut file = fs::File::create(dest).await?;
    let mut hasher = Sha512::new();
    let mut done = 0;
    while let Some(chunk) = response.chunk().await? {
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
        done += chunk.len() as u64;
        progress(done, total);
    }
    file.flush().await?;

    let actual = BASE64.encode(hasher.finalize());
    if actual != release.sha512 {
        return Err(Error::ChecksumMismatch {
            expected: release.sha512.clone(),
            actual,
        });
    }
    Ok(())
}

async fn unpack(zip: &Path, dest: &Path) -> Result<()> {
    let status = Command::new("/usr/bin/ditto")
        .arg("-x")
        .arg("-k")
        .arg(zip)
        .arg(dest)
        .stdin(Stdio::null())
        .status()
        .await?;
    if status.success() {
        Ok(())
    } else {
        Err(Error::Extract(status.to_string()))
    }
}

fn find_executable(dir: &Path) -> Result<PathBuf> {
    search(dir, 3).ok_or_else(|| Error::MissingExecutable(dir.to_path_buf()))
}

fn search(dir: &Path, depth: u8) -> Option<PathBuf> {
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if kind.is_file() && entry.file_name() == "beeper-server" {
            return Some(path);
        }
        if kind.is_dir()
            && depth > 0
            && let Some(found) = search(&path, depth - 1)
        {
            return Some(found);
        }
    }
    None
}

/// `codesign` checks the whole signature, so a modified binary fails too.
async fn is_genuine(executable: &Path) -> bool {
    Command::new("/usr/bin/codesign")
        .args(["--verify", "--strict"])
        .arg(format!("-R={SIGNING_REQUIREMENT}"))
        .arg(executable)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|status| status.success())
}

async fn read_record(paths: &Paths) -> Option<Installed> {
    let text = fs::read(paths.record()).await.ok()?;
    serde_json::from_slice(&text).ok()
}

async fn write_record(paths: &Paths, installed: &Installed) -> Result<()> {
    let tmp = paths.record().with_extension("json.tmp");
    fs::write(&tmp, serde_json::to_vec_pretty(installed)?).await?;
    fs::rename(&tmp, paths.record()).await?;
    Ok(())
}

async fn remove_other_versions(versions: &Path, keep: &str) {
    let Ok(mut entries) = fs::read_dir(versions).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if entry.file_name() == keep {
            continue;
        }
        let path = entry.path();
        if entry.file_type().await.is_ok_and(|t| t.is_dir()) {
            let _ = fs::remove_dir_all(&path).await;
        } else {
            let _ = fs::remove_file(&path).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_binaries_not_signed_by_automattic() {
        assert!(!is_genuine(Path::new("/bin/ls")).await);
        assert!(!is_genuine(Path::new("/does/not/exist")).await);
    }
}
