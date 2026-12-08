use std::future::Future;
use std::time::Duration;

use peeper_core::{BeeperClient, Secret};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};

use crate::Paths;
use crate::error::Error;
use crate::install::find_installed;
use crate::process::ServerProcess;

const DEFAULT_POLICY: BackoffPolicy = BackoffPolicy {
    initial: Duration::from_secs(1),
    max: Duration::from_secs(30),
    stable_window: Duration::from_secs(30),
};

/// Live status of the supervised Beeper Server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerState {
    Starting,
    Running {
        base_url: String,
    },
    /// A start failed or the Server crashed; trying again after `retry_in`.
    Retrying {
        attempt: u32,
        retry_in: Duration,
        last_error: String,
    },
    /// Can't start and retrying won't help (e.g. the install is gone or no
    /// longer passes the signature check). Reinstall, then spawn a new supervisor.
    Failed {
        error: String,
    },
    Stopped,
}

/// Supervises a Beeper Server child process: starts it, restarts it with
/// exponential backoff if it crashes, and stops it cleanly on [`shutdown`](Self::shutdown).
///
/// Dropping the handle requests shutdown, but the Server only gets a clean
/// SIGTERM if the tokio runtime keeps running; when the app quits, await
/// [`shutdown`](Self::shutdown) instead.
#[derive(Debug)]
pub struct ServerSupervisor {
    state: watch::Receiver<ServerState>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl ServerSupervisor {
    /// Runs the Server installed under `paths`. Each start re-checks the
    /// install, so a newer version installed meanwhile is picked up on restart.
    pub fn spawn(paths: Paths) -> Self {
        Self::spawn_with(DEFAULT_POLICY, move |shutdown| {
            let paths = paths.clone();
            async move {
                let installed = find_installed(&paths).await.ok_or_else(|| {
                    StartFailure::Fatal(
                        "Beeper Server is not installed or failed its signature check".to_owned(),
                    )
                })?;
                ServerProcess::start_until(&installed, &paths, wait_shutdown(shutdown))
                    .await
                    .map_err(StartFailure::from)
            }
        })
    }

    fn spawn_with<P, F, Fut>(policy: BackoffPolicy, start: F) -> Self
    where
        P: ManagedProcess + Send + 'static,
        F: FnMut(watch::Receiver<bool>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<P, StartFailure>> + Send + 'static,
    {
        let (state_tx, state_rx) = watch::channel(ServerState::Starting);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(run_loop(policy, start, state_tx, shutdown_rx));
        Self {
            state: state_rx,
            shutdown_tx,
            task: Some(task),
        }
    }

    /// Subscribes to state changes (always starts with the latest state).
    pub fn state(&self) -> watch::Receiver<ServerState> {
        self.state.clone()
    }

    /// Waits until the Server is running and returns its base URL, or `None`
    /// if it failed or stopped first.
    pub async fn wait_running(&self) -> Option<String> {
        let mut rx = self.state.clone();
        loop {
            match &*rx.borrow_and_update() {
                ServerState::Running { base_url } => return Some(base_url.clone()),
                ServerState::Failed { .. } | ServerState::Stopped => return None,
                ServerState::Starting | ServerState::Retrying { .. } => {}
            }
            if rx.changed().await.is_err() {
                return None;
            }
        }
    }

    /// Clients for `EventLoop`: `Some` while the Server runs and a token is
    /// set, `None` otherwise. A new client is sent only when the URL (which
    /// changes on every restart) or the token changes.
    pub fn clients(
        &self,
        token: watch::Receiver<Option<Secret>>,
    ) -> watch::Receiver<Option<BeeperClient>> {
        let (tx, rx) = watch::channel(None);
        tokio::spawn(feed_clients(self.state.clone(), token, tx));
        rx
    }

    /// Requests shutdown and waits until the Server has exited.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for ServerSupervisor {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

enum StartFailure {
    Retry(String),
    Fatal(String),
}

impl From<Error> for StartFailure {
    fn from(err: Error) -> Self {
        let fatal = matches!(
            &err,
            Error::Io(io) if matches!(
                io.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied
            )
        );
        let message = describe(&err);
        if fatal {
            Self::Fatal(message)
        } else {
            Self::Retry(message)
        }
    }
}

/// The error and its causes, e.g. "I/O error: No such file or directory".
fn describe(err: &dyn std::error::Error) -> String {
    let mut message = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

#[derive(Debug, Clone, Copy)]
struct BackoffPolicy {
    initial: Duration,
    max: Duration,
    stable_window: Duration,
}

impl BackoffPolicy {
    fn delay(self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(16);
        let factor = 1u32 << shift;
        self.initial.saturating_mul(factor).min(self.max)
    }
}

trait ManagedProcess {
    fn base_url(&self) -> &str;
    fn wait_exit(&mut self) -> impl Future<Output = String> + Send;
    fn stop(self) -> impl Future<Output = ()> + Send;
}

impl ManagedProcess for ServerProcess {
    fn base_url(&self) -> &str {
        ServerProcess::base_url(self)
    }

    async fn wait_exit(&mut self) -> String {
        match self.wait().await {
            Ok(status) => format!("exited ({status})"),
            Err(err) => format!("wait failed ({err})"),
        }
    }

    async fn stop(self) {
        let _ = self.shutdown().await;
    }
}

async fn run_loop<P, F, Fut>(
    policy: BackoffPolicy,
    mut start: F,
    state_tx: watch::Sender<ServerState>,
    mut shutdown_rx: watch::Receiver<bool>,
) where
    P: ManagedProcess,
    F: FnMut(watch::Receiver<bool>) -> Fut,
    Fut: Future<Output = Result<P, StartFailure>>,
{
    let mut failures: u32 = 0;

    loop {
        if *shutdown_rx.borrow() {
            break;
        }
        set_state(&state_tx, ServerState::Starting);

        // Not raced against shutdown: `start` watches it and stops the
        // half-started Server itself, gracefully.
        let started = start(shutdown_rx.clone()).await;
        if *shutdown_rx.borrow() {
            if let Ok(process) = started {
                process.stop().await;
            }
            break;
        }

        let mut process = match started {
            Ok(process) => process,
            Err(StartFailure::Fatal(error)) => {
                set_state(&state_tx, ServerState::Failed { error });
                wait_shutdown(shutdown_rx.clone()).await;
                break;
            }
            Err(StartFailure::Retry(error)) => {
                failures = failures.saturating_add(1);
                if retry_after(policy, failures, error, &state_tx, &mut shutdown_rx).await {
                    break;
                }
                continue;
            }
        };

        let started_at = Instant::now();
        set_state(
            &state_tx,
            ServerState::Running {
                base_url: process.base_url().to_owned(),
            },
        );

        let exit_reason = tokio::select! {
            biased;
            () = wait_shutdown(shutdown_rx.clone()) => {
                process.stop().await;
                break;
            }
            reason = process.wait_exit() => reason,
        };

        // Ran long enough to count as healthy: reset crash-loop backoff.
        if started_at.elapsed() >= policy.stable_window {
            failures = 0;
        }
        failures = failures.saturating_add(1);
        if retry_after(policy, failures, exit_reason, &state_tx, &mut shutdown_rx).await {
            break;
        }
    }

    set_state(&state_tx, ServerState::Stopped);
}

/// Reports `Retrying` and sleeps. Returns `true` if shutdown arrived meanwhile.
async fn retry_after(
    policy: BackoffPolicy,
    attempt: u32,
    last_error: String,
    state_tx: &watch::Sender<ServerState>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    let retry_in = policy.delay(attempt);
    set_state(
        state_tx,
        ServerState::Retrying {
            attempt,
            retry_in,
            last_error,
        },
    );
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown_rx.clone()) => true,
        () = sleep(retry_in) => false,
    }
}

async fn feed_clients(
    mut state: watch::Receiver<ServerState>,
    mut token: watch::Receiver<Option<Secret>>,
    tx: watch::Sender<Option<BeeperClient>>,
) {
    let mut current: Option<(String, Secret)> = None;
    loop {
        let url = match &*state.borrow_and_update() {
            ServerState::Running { base_url } => Some(base_url.clone()),
            _ => None,
        };
        let next = url.zip(token.borrow_and_update().clone());
        let same = match (&current, &next) {
            (Some((u1, t1)), Some((u2, t2))) => u1 == u2 && t1.expose() == t2.expose(),
            (None, None) => true,
            _ => false,
        };
        if !same {
            let client = next
                .as_ref()
                .and_then(|(url, token)| BeeperClient::new(url, Some(token.clone())).ok());
            current = next;
            if tx.send(client).is_err() {
                return;
            }
        }
        tokio::select! {
            () = tx.closed() => return,
            () = wait_changed(&mut state) => {}
            () = wait_changed(&mut token) => {}
        }
    }
}

fn set_state(tx: &watch::Sender<ServerState>, next: ServerState) {
    tx.send_if_modified(|cur| {
        if *cur == next {
            false
        } else {
            *cur = next;
            true
        }
    });
}

async fn wait_shutdown(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|&stop| stop).await;
}

/// Waits for a `watch` update; stays pending forever once the sender is gone.
async fn wait_changed<T>(rx: &mut watch::Receiver<T>) {
    if rx.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    use tokio::sync::oneshot;

    use super::*;

    struct FakeProcess {
        url: String,
        crash_rx: Option<oneshot::Receiver<String>>,
        stopped: Arc<AtomicU32>,
    }

    impl ManagedProcess for FakeProcess {
        fn base_url(&self) -> &str {
            &self.url
        }

        async fn wait_exit(&mut self) -> String {
            match &mut self.crash_rx {
                Some(rx) => rx.await.unwrap_or_else(|_| "crashed".to_owned()),
                None => std::future::pending().await,
            }
        }

        async fn stop(self) {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn fast_policy() -> BackoffPolicy {
        BackoffPolicy {
            initial: Duration::from_millis(10),
            max: Duration::from_millis(40),
            stable_window: Duration::from_millis(60),
        }
    }

    fn fake(url: &str, crash_rx: Option<oneshot::Receiver<String>>) -> FakeProcess {
        FakeProcess {
            url: url.to_owned(),
            crash_rx,
            stopped: Arc::new(AtomicU32::new(0)),
        }
    }

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(DEFAULT_POLICY.delay(1), Duration::from_secs(1));
        assert_eq!(DEFAULT_POLICY.delay(2), Duration::from_secs(2));
        assert_eq!(DEFAULT_POLICY.delay(3), Duration::from_secs(4));
        assert_eq!(DEFAULT_POLICY.delay(4), Duration::from_secs(8));
        assert_eq!(DEFAULT_POLICY.delay(5), Duration::from_secs(16));
        assert_eq!(DEFAULT_POLICY.delay(6), Duration::from_secs(30));
        assert_eq!(DEFAULT_POLICY.delay(20), Duration::from_secs(30));
    }

    #[test]
    fn supervisor_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<ServerSupervisor>();
        assert_send_sync::<ServerState>();
    }

    #[test]
    fn missing_or_unrunnable_binaries_are_fatal() {
        use std::io::{Error as IoError, ErrorKind};
        let io = |kind| StartFailure::from(Error::Io(IoError::from(kind)));
        assert!(
            matches!(io(ErrorKind::NotFound), StartFailure::Fatal(m) if m.contains("I/O error: "))
        );
        assert!(matches!(
            io(ErrorKind::PermissionDenied),
            StartFailure::Fatal(_)
        ));
        assert!(matches!(io(ErrorKind::AddrInUse), StartFailure::Retry(_)));
        assert!(matches!(
            StartFailure::from(Error::StartTimeout),
            StartFailure::Retry(_)
        ));
    }

    #[tokio::test]
    async fn restarts_on_crash_and_stops_cleanly() {
        let starts = Arc::new(AtomicU32::new(0));
        let stopped = Arc::new(AtomicU32::new(0));
        let (crash1_tx, crash1_rx) = oneshot::channel();
        let (crash2_tx, crash2_rx) = oneshot::channel();
        let crashes = Arc::new(std::sync::Mutex::new(vec![crash2_rx, crash1_rx]));

        let starts_clone = Arc::clone(&starts);
        let stopped_clone = Arc::clone(&stopped);
        let supervisor = ServerSupervisor::spawn_with(fast_policy(), move |_shutdown| {
            let n = starts_clone.fetch_add(1, Ordering::SeqCst) + 1;
            let stopped = Arc::clone(&stopped_clone);
            let crash_rx = (n != 2).then(|| crashes.lock().unwrap().pop()).flatten();
            async move {
                if n == 2 {
                    return Err(StartFailure::Retry("port busy".to_owned()));
                }
                Ok(FakeProcess {
                    url: format!("http://127.0.0.1:{}", 50000 + n),
                    crash_rx,
                    stopped,
                })
            }
        });

        let mut state = supervisor.state();
        assert_eq!(
            supervisor.wait_running().await.as_deref(),
            Some("http://127.0.0.1:50001")
        );

        // Crash the first process: attempt 1 -> start #2 fails (attempt 2) -> start #3 succeeds.
        let _ = crash1_tx.send("killed by SIGKILL".to_owned());
        state
            .wait_for(|s| matches!(s, ServerState::Retrying { attempt: 1, .. }))
            .await
            .unwrap();
        state
            .wait_for(|s| matches!(s, ServerState::Retrying { attempt: 2, .. }))
            .await
            .unwrap();
        state
            .wait_for(|s| {
                matches!(
                    s,
                    ServerState::Running { base_url } if base_url == "http://127.0.0.1:50003"
                )
            })
            .await
            .unwrap();

        // Wait past stable_window, then crash again: backoff should reset back to attempt 1.
        sleep(Duration::from_millis(80)).await;
        let _ = crash2_tx.send("late crash".to_owned());
        state
            .wait_for(|s| matches!(s, ServerState::Retrying { attempt: 1, .. }))
            .await
            .unwrap();
        state
            .wait_for(|s| {
                matches!(
                    s,
                    ServerState::Running { base_url } if base_url == "http://127.0.0.1:50004"
                )
            })
            .await
            .unwrap();

        supervisor.shutdown().await;
        assert_eq!(*state.borrow(), ServerState::Stopped);
        assert_eq!(stopped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fatal_start_failure_stops_retrying() {
        let starts = Arc::new(AtomicU32::new(0));
        let starts_clone = Arc::clone(&starts);
        let supervisor = ServerSupervisor::spawn_with(fast_policy(), move |_shutdown| {
            starts_clone.fetch_add(1, Ordering::SeqCst);
            async { Err::<FakeProcess, _>(StartFailure::Fatal("not installed".to_owned())) }
        });

        assert_eq!(supervisor.wait_running().await, None);
        sleep(Duration::from_millis(50)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        assert_eq!(
            *supervisor.state().borrow(),
            ServerState::Failed {
                error: "not installed".to_owned()
            }
        );

        let mut state = supervisor.state();
        supervisor.shutdown().await;
        assert_eq!(*state.borrow_and_update(), ServerState::Stopped);
    }

    #[tokio::test]
    async fn shutdown_during_start_is_left_to_the_start() {
        // A start that only finishes once shutdown is requested, like `start_until`.
        let supervisor = ServerSupervisor::spawn_with(fast_policy(), |shutdown| async move {
            wait_shutdown(shutdown).await;
            Err::<FakeProcess, _>(StartFailure::Retry("cancelled".to_owned()))
        });
        let mut state = supervisor.state();
        assert_eq!(*state.borrow_and_update(), ServerState::Starting);

        supervisor.shutdown().await;
        assert_eq!(*state.borrow_and_update(), ServerState::Stopped);
    }

    #[tokio::test]
    async fn clients_follow_the_url_and_token() {
        let (crash_tx, crash_rx) = oneshot::channel();
        let mut crash_rx = Some(crash_rx);
        let starts = Arc::new(AtomicU32::new(0));
        let supervisor = ServerSupervisor::spawn_with(fast_policy(), move |_shutdown| {
            let n = starts.fetch_add(1, Ordering::SeqCst) + 1;
            let process = fake(&format!("http://127.0.0.1:{}", 50000 + n), crash_rx.take());
            async move { Ok(process) }
        });

        let (token_tx, token_rx) = watch::channel(None);
        let mut clients = supervisor.clients(token_rx);
        let ws_url = |c: &Option<BeeperClient>| c.as_ref().map(|c| c.ws_url().unwrap().to_string());

        // Running, but no token yet: no client.
        supervisor.wait_running().await;
        sleep(Duration::from_millis(20)).await;
        assert_eq!(ws_url(&clients.borrow_and_update()), None);

        token_tx.send(Some(Secret::new("tok"))).unwrap();
        clients.changed().await.unwrap();
        assert_eq!(
            ws_url(&clients.borrow_and_update()).as_deref(),
            Some("ws://127.0.0.1:50001/v1/ws")
        );

        // Crash: `None` while retrying, then a client for the new port.
        crash_tx.send("crash".to_owned()).unwrap();
        clients.wait_for(Option::is_none).await.unwrap();
        let next = clients.wait_for(Option::is_some).await.unwrap().clone();
        assert_eq!(ws_url(&next).as_deref(), Some("ws://127.0.0.1:50002/v1/ws"));

        supervisor.shutdown().await;
        clients.wait_for(Option::is_none).await.unwrap();
    }
}
