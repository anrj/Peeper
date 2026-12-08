use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use peeper_core::{BeeperClient, Secret};
use tokio::fs;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::{sleep, timeout};

use crate::Paths;
use crate::error::{Error, Result};
use crate::install::Installed;

const READY_PREFIX: &str = "Beeper Server Desktop API: ";
/// The first run unpacks ~220 MB into `~/Library/Caches/BeeperServer` first.
const READY_TIMEOUT: Duration = Duration::from_secs(180);
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
const START_ATTEMPTS: usize = 3;

/// A running Beeper Server. Dropping it kills the Server; prefer [`shutdown`](Self::shutdown).
#[derive(Debug)]
pub struct ServerProcess {
    child: Child,
    base_url: String,
    pid_file: PathBuf,
}

impl ServerProcess {
    /// Starts the Server on a free local port and waits until its API answers.
    pub async fn start(installed: &Installed, paths: &Paths) -> Result<Self> {
        fs::create_dir_all(paths.data_dir()).await?;
        // Two Servers on one data dir would corrupt it.
        stop_leftover(paths).await;

        let mut attempt = 1;
        loop {
            // The port can be taken before the Server binds it; it then exits and we retry.
            match spawn(installed, paths, free_port()?).await {
                Err(Error::ExitedEarly(_)) if attempt < START_ATTEMPTS => attempt += 1,
                result => return result,
            }
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn client(&self, token: Option<Secret>) -> peeper_core::Result<BeeperClient> {
        BeeperClient::new(&self.base_url, token)
    }

    /// SIGTERM, then SIGKILL if it hasn't exited after a few seconds.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some(pid) = self.child.id() {
            signal(pid_t(pid), libc::SIGTERM);
            if timeout(STOP_TIMEOUT, self.child.wait()).await.is_err() {
                self.child.kill().await?;
            }
        }
        let _ = fs::remove_file(&self.pid_file).await;
        Ok(())
    }
}

async fn spawn(installed: &Installed, paths: &Paths, port: u16) -> Result<ServerProcess> {
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(paths.log_file())?;
    log.set_len(0)?;
    let mut child = Command::new(&installed.executable)
        .arg("--host=127.0.0.1")
        .arg(format!("--port={port}"))
        .arg(format!("--data-dir={}", paths.data_dir().display()))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(log.try_clone()?)
        .kill_on_drop(true)
        .spawn()?;

    let pid_file = paths.pid_file();
    if let Some(pid) = child.id() {
        fs::write(&pid_file, pid.to_string()).await?;
    }

    let stdout = child.stdout.take().expect("stdout is piped");
    let mut reader = BufReader::new(stdout);
    let mut log = fs::File::from_std(log);

    let ready = timeout(READY_TIMEOUT, wait_for_ready(&mut reader, &mut log)).await;
    match ready {
        Ok(Ok(Some(base_url))) => {
            // Keep draining stdout, or the Server blocks once the pipe fills.
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut reader, &mut log).await;
            });
            Ok(ServerProcess {
                child,
                base_url,
                pid_file,
            })
        }
        Ok(Ok(None)) => {
            let status = child.wait().await?;
            let _ = fs::remove_file(&pid_file).await;
            Err(Error::ExitedEarly(status.to_string()))
        }
        Ok(Err(err)) => {
            let _ = child.kill().await;
            let _ = fs::remove_file(&pid_file).await;
            Err(err.into())
        }
        Err(_) => {
            child.kill().await?;
            let _ = fs::remove_file(&pid_file).await;
            Err(Error::StartTimeout)
        }
    }
}

/// Copies stdout to the log until the ready line. `None` if stdout closed first.
async fn wait_for_ready(
    reader: &mut BufReader<ChildStdout>,
    log: &mut fs::File,
) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if reader.read_until(b'\n', &mut buf).await? == 0 {
            return Ok(None);
        }
        log.write_all(&buf).await?;
        let line = String::from_utf8_lossy(&buf);
        if let Some(url) = ready_url(&line) {
            return Ok(Some(url));
        }
    }
}

fn ready_url(line: &str) -> Option<String> {
    let url = line.strip_prefix(READY_PREFIX)?.trim();
    Some(url.trim_end_matches('/').to_owned())
}

/// A port the OS says is free.
fn free_port() -> Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

/// Stops a Server that outlived a crashed Peeper, if the pid file still points at one.
async fn stop_leftover(paths: &Paths) {
    let pid_file = paths.pid_file();
    let Ok(text) = fs::read_to_string(&pid_file).await else {
        return;
    };
    let versions = std::fs::canonicalize(paths.versions()).ok();
    if let Ok(pid) = text.trim().parse::<libc::pid_t>()
        && pid > 0
        && process_path(pid).is_some_and(|path| is_our_server(&path, versions.as_deref()))
    {
        signal(pid, libc::SIGTERM);
        wait_until_dead(pid, 20, Duration::from_millis(500)).await;
        if alive(pid) {
            signal(pid, libc::SIGKILL);
            wait_until_dead(pid, 10, Duration::from_millis(100)).await;
        }
    }
    let _ = fs::remove_file(&pid_file).await;
}

async fn wait_until_dead(pid: libc::pid_t, checks: usize, interval: Duration) {
    for _ in 0..checks {
        if !alive(pid) {
            return;
        }
        sleep(interval).await;
    }
}

fn is_our_server(path: &Path, versions_dir: Option<&Path>) -> bool {
    let Some(versions_dir) = versions_dir else {
        return false;
    };
    path.starts_with(versions_dir) && path.file_name().is_some_and(|name| name == "beeper-server")
}

fn pid_t(pid: u32) -> libc::pid_t {
    libc::pid_t::try_from(pid).expect("macOS pids fit in pid_t")
}

fn signal(pid: libc::pid_t, sig: libc::c_int) {
    if pid <= 0 {
        return;
    }
    // SAFETY: `pid > 0` targets one process; `kill` accepts any signal number.
    unsafe {
        libc::kill(pid, sig);
    }
}

fn alive(pid: libc::pid_t) -> bool {
    if pid <= 0 {
        return false;
    }
    // SAFETY: `pid > 0` and signal 0 only checks that the process exists.
    unsafe { libc::kill(pid, 0) == 0 }
}

/// The executable of a running process, so we never signal an unrelated reused pid.
fn process_path(pid: libc::pid_t) -> Option<PathBuf> {
    let mut buf = vec![0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: `buf` is writable for the length we pass.
    let len =
        unsafe { libc::proc_pidpath(pid, buf.as_mut_ptr().cast(), u32::try_from(buf.len()).ok()?) };
    let len = usize::try_from(len).ok().filter(|&n| n > 0)?;
    Some(PathBuf::from(OsStr::from_bytes(&buf[..len])))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_ready_line() {
        assert_eq!(
            ready_url("Beeper Server Desktop API: http://127.0.0.1:23480/").as_deref(),
            Some("http://127.0.0.1:23480")
        );
        assert_eq!(ready_url("[RollingLogger] sqlite_worker-1 /tmp/x"), None);
    }

    #[test]
    fn finds_our_own_executable() {
        let me = std::env::current_exe().unwrap();
        let pid = pid_t(std::process::id());
        assert_eq!(process_path(pid), Some(me));
    }

    #[test]
    fn matches_only_our_server_versions() {
        let versions =
            Path::new("/Users/me/Library/Application Support/Peeper/beeper-server/versions");
        assert!(is_our_server(
            &versions.join("4.3.386/beeper-server"),
            Some(versions)
        ));
        assert!(is_our_server(
            &versions.join("4.3.390/beeper-server"),
            Some(versions)
        ));
        assert!(!is_our_server(
            Path::new("/usr/bin/beeper-server"),
            Some(versions)
        ));
        assert!(!is_our_server(
            &versions.join("4.3.386/other"),
            Some(versions)
        ));
        assert!(!is_our_server(
            &versions.join("4.3.386/beeper-server"),
            None
        ));
    }
}
