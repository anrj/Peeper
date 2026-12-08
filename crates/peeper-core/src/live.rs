use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite;

use crate::client::BeeperClient;
use crate::error::Error;
use crate::events::{EventStream, WsEvent, WsSignal};

const DEFAULT_CONFIG: LoopConfig = LoopConfig {
    initial_backoff: Duration::from_millis(500),
    max_backoff: Duration::from_secs(30),
    stable_window: Duration::from_secs(15),
    heartbeat_interval: Duration::from_secs(30),
    heartbeat_timeout: Duration::from_secs(15),
    channel_capacity: 256,
    jitter: true,
};

/// High-level connection state of [`EventLoop`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionState {
    /// No client is configured yet (e.g. waiting for the server to start or sign in).
    Idle,
    Connecting,
    Connected,
    Reconnecting {
        attempt: u32,
        retry_in: Duration,
        last_error: String,
    },
    /// Rejected with 401/403 or missing token; paused until the client updates
    /// or [`EventLoop::reconnect_now`] is called.
    AuthRequired,
    Stopped,
}

/// Items emitted by [`EventLoop`] for the sync/state layer.
#[derive(Debug)]
pub enum LiveEvent {
    /// Connected and subscribed. When `reconnected` is `true`, refetch over HTTP
    /// to catch up on changes missed while disconnected.
    Connected { reconnected: bool },
    /// A gap in `seq` numbers was detected on this connection; refetch over HTTP.
    GapDetected { expected: u64, got: u64 },
    /// A decoded `/v1/ws` event.
    Event(Box<WsEvent>),
}

/// Runs a reconnecting `/v1/ws` loop with heartbeats, jittered backoff, and
/// sequence-gap detection.
///
/// Reacts immediately when `clients` changes (e.g. Beeper Server restarted on
/// a new port or the token changed) or when [`reconnect_now`](Self::reconnect_now)
/// is called (e.g. after macOS wakes from sleep).
///
/// Dropping either this handle or the [`mpsc::Receiver<LiveEvent>`] stops the loop.
#[derive(Debug)]
pub struct EventLoop {
    state: watch::Receiver<ConnectionState>,
    reconnect_tx: watch::Sender<u64>,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl EventLoop {
    pub fn spawn(
        clients: watch::Receiver<Option<BeeperClient>>,
    ) -> (Self, mpsc::Receiver<LiveEvent>) {
        Self::spawn_with(clients, DEFAULT_CONFIG)
    }

    fn spawn_with(
        clients: watch::Receiver<Option<BeeperClient>>,
        config: LoopConfig,
    ) -> (Self, mpsc::Receiver<LiveEvent>) {
        let (state_tx, state_rx) = watch::channel(ConnectionState::Idle);
        let (event_tx, event_rx) = mpsc::channel(config.channel_capacity);
        let (reconnect_tx, reconnect_rx) = watch::channel(0u64);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = Runner {
            config,
            clients_rx: clients,
            state_tx,
            event_tx,
            reconnect_rx,
            shutdown_rx,
        };
        let task = tokio::spawn(runner.run());
        let handle = Self {
            state: state_rx,
            reconnect_tx,
            shutdown_tx,
            task: Some(task),
        };
        (handle, event_rx)
    }

    /// Subscribes to connection state updates (always starts with the latest state).
    pub fn state(&self) -> watch::Receiver<ConnectionState> {
        self.state.clone()
    }

    /// Forces an immediate reconnect, bypassing any backoff sleep or active socket.
    ///
    /// Call this after macOS wakes from sleep or network reachability changes.
    pub fn reconnect_now(&self) {
        self.reconnect_tx.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Stops the loop and waits for the background task to exit.
    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for EventLoop {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

#[derive(Debug, Clone, Copy)]
struct LoopConfig {
    initial_backoff: Duration,
    max_backoff: Duration,
    stable_window: Duration,
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
    channel_capacity: usize,
    jitter: bool,
}

impl LoopConfig {
    fn delay(self, attempt: u32) -> Duration {
        let shift = attempt.saturating_sub(1).min(16);
        let base = self
            .initial_backoff
            .saturating_mul(1u32 << shift)
            .min(self.max_backoff);
        if !self.jitter {
            return base;
        }
        // ±25% jitter (0.75x..=1.25x) using subsecond time mixed with attempt.
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::from(d.subsec_nanos()));
        let mut x = nanos ^ u64::from(attempt).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        x ^= x >> 30;
        x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x ^= x >> 27;
        let permille = 750 + (x % 501);
        let ms = u64::try_from(base.as_millis()).unwrap_or(u64::MAX);
        Duration::from_millis(ms.saturating_mul(permille) / 1000)
    }
}

enum WaitOutcome {
    Stop,
    Immediate,
    Elapsed,
}

enum PumpExit {
    Stop,
    ReconnectNow,
    Dropped(String),
}

struct Runner {
    config: LoopConfig,
    clients_rx: watch::Receiver<Option<BeeperClient>>,
    state_tx: watch::Sender<ConnectionState>,
    event_tx: mpsc::Sender<LiveEvent>,
    reconnect_rx: watch::Receiver<u64>,
    shutdown_rx: watch::Receiver<bool>,
}

impl Runner {
    async fn run(mut self) {
        let mut attempt: u32 = 0;
        let mut ever_connected = false;

        loop {
            if *self.shutdown_rx.borrow() || self.event_tx.is_closed() {
                break;
            }

            let Some(client) = self.clients_rx.borrow_and_update().clone() else {
                attempt = 0;
                self.set_state(ConnectionState::Idle);
                tokio::select! {
                    biased;
                    () = wait_shutdown(&mut self.shutdown_rx) => break,
                    () = self.event_tx.closed() => break,
                    () = wait_changed(&mut self.clients_rx) => continue,
                }
            };

            // Mark any earlier `reconnect_now()` calls as consumed before connecting.
            let _ = *self.reconnect_rx.borrow_and_update();
            self.set_state(ConnectionState::Connecting);

            let connected = tokio::select! {
                biased;
                () = wait_shutdown(&mut self.shutdown_rx) => break,
                () = self.event_tx.closed() => break,
                () = wait_changed(&mut self.clients_rx) => {
                    attempt = 0;
                    continue;
                }
                res = EventStream::connect(&client) => res,
            };

            let mut stream = match connected {
                Ok(stream) => stream,
                Err(err) if is_auth_error(&err) => {
                    attempt = 0;
                    self.set_state(ConnectionState::AuthRequired);
                    tokio::select! {
                        biased;
                        () = wait_shutdown(&mut self.shutdown_rx) => break,
                        () = self.event_tx.closed() => break,
                        () = wait_changed(&mut self.clients_rx) => continue,
                        () = wait_changed(&mut self.reconnect_rx) => continue,
                    }
                }
                Err(err) => {
                    if !self
                        .backoff_before_retry(&mut attempt, err.to_string())
                        .await
                    {
                        break;
                    }
                    continue;
                }
            };

            let connected_at = Instant::now();
            let reconnected = ever_connected;
            ever_connected = true;
            self.set_state(ConnectionState::Connected);
            if !self.send_event(LiveEvent::Connected { reconnected }).await {
                break;
            }

            match self.pump_connection(&mut stream).await {
                PumpExit::Stop => break,
                PumpExit::ReconnectNow => attempt = 0,
                PumpExit::Dropped(reason) => {
                    if connected_at.elapsed() >= self.config.stable_window {
                        attempt = 0;
                    }
                    if !self.backoff_before_retry(&mut attempt, reason).await {
                        break;
                    }
                }
            }
        }

        self.set_state(ConnectionState::Stopped);
    }

    fn set_state(&self, next: ConnectionState) {
        self.state_tx.send_if_modified(|cur| {
            if *cur == next {
                false
            } else {
                *cur = next;
                true
            }
        });
    }

    async fn backoff_before_retry(&mut self, attempt: &mut u32, last_error: String) -> bool {
        *attempt = attempt.saturating_add(1);
        let retry_in = self.config.delay(*attempt);
        self.set_state(ConnectionState::Reconnecting {
            attempt: *attempt,
            retry_in,
            last_error,
        });
        match tokio::select! {
            biased;
            () = wait_shutdown(&mut self.shutdown_rx) => WaitOutcome::Stop,
            () = self.event_tx.closed() => WaitOutcome::Stop,
            () = wait_changed(&mut self.clients_rx) => WaitOutcome::Immediate,
            () = wait_changed(&mut self.reconnect_rx) => WaitOutcome::Immediate,
            () = sleep(retry_in) => WaitOutcome::Elapsed,
        } {
            WaitOutcome::Stop => false,
            WaitOutcome::Immediate => {
                *attempt = 0;
                true
            }
            WaitOutcome::Elapsed => true,
        }
    }

    async fn pump_connection(&mut self, stream: &mut EventStream) -> PumpExit {
        let mut last_seq: Option<u64> = None;
        let mut awaiting_pong = false;
        let mut deadline = Instant::now() + self.config.heartbeat_interval;

        loop {
            tokio::select! {
                biased;
                () = wait_shutdown(&mut self.shutdown_rx) => return PumpExit::Stop,
                () = self.event_tx.closed() => return PumpExit::Stop,
                () = wait_changed(&mut self.clients_rx) => return PumpExit::ReconnectNow,
                () = wait_changed(&mut self.reconnect_rx) => return PumpExit::ReconnectNow,
                () = sleep_until(deadline) => {
                    if awaiting_pong {
                        return PumpExit::Dropped("heartbeat timed out".to_owned());
                    }
                    match timeout(self.config.heartbeat_timeout, stream.send_ping()).await {
                        Ok(Ok(())) => {
                            awaiting_pong = true;
                            deadline = Instant::now() + self.config.heartbeat_timeout;
                        }
                        Ok(Err(err)) => return PumpExit::Dropped(err.to_string()),
                        Err(_) => return PumpExit::Dropped("ping timed out".to_owned()),
                    }
                }
                signal = stream.next_signal() => match signal {
                    Ok(Some(WsSignal::Pong)) => {
                        awaiting_pong = false;
                        deadline = Instant::now() + self.config.heartbeat_interval;
                    }
                    Ok(Some(WsSignal::Event { seq, event })) => {
                        awaiting_pong = false;
                        deadline = Instant::now() + self.config.heartbeat_interval;
                        if let Some(seq) = seq {
                            if let Some(prev) = last_seq
                                && seq > prev + 1
                                && !self
                                    .send_event(LiveEvent::GapDetected {
                                        expected: prev + 1,
                                        got: seq,
                                    })
                                    .await
                            {
                                return PumpExit::Stop;
                            }
                            last_seq = Some(seq);
                        }
                        if !self.send_event(LiveEvent::Event(event)).await {
                            return PumpExit::Stop;
                        }
                    }
                    Ok(None) => return PumpExit::Dropped("server closed connection".to_owned()),
                    Err(err) => return PumpExit::Dropped(err.to_string()),
                }
            }
        }
    }

    async fn send_event(&mut self, item: LiveEvent) -> bool {
        tokio::select! {
            biased;
            () = wait_shutdown(&mut self.shutdown_rx) => false,
            res = self.event_tx.send(item) => res.is_ok(),
        }
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|&stop| stop).await;
}

/// Waits for a `watch` update; stays pending forever if the sender was dropped
/// (e.g. a caller passed a static client and dropped the sender).
async fn wait_changed<T>(rx: &mut watch::Receiver<T>) {
    if rx.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

fn is_auth_error(err: &Error) -> bool {
    match err {
        Error::MissingToken | Error::Unauthorized { .. } | Error::InvalidHeader(_) => true,
        Error::WebSocket(ws) => matches!(
            ws.as_ref(),
            tungstenite::Error::Http(resp)
                if resp.status() == tungstenite::http::StatusCode::UNAUTHORIZED
                    || resp.status() == tungstenite::http::StatusCode::FORBIDDEN
        ),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message as Frame;

    use super::*;
    use crate::secret::Secret;

    fn test_config() -> LoopConfig {
        LoopConfig {
            initial_backoff: Duration::from_millis(20),
            max_backoff: Duration::from_millis(80),
            stable_window: Duration::from_millis(50),
            heartbeat_interval: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(5),
            channel_capacity: 32,
            jitter: false,
        }
    }

    fn client_for(addr: std::net::SocketAddr) -> BeeperClient {
        BeeperClient::new(&format!("http://{addr}"), Some(Secret::new("tok"))).unwrap()
    }

    #[test]
    fn backoff_respects_bounds_and_jitter() {
        let mut cfg = DEFAULT_CONFIG;
        cfg.jitter = false;
        assert_eq!(cfg.delay(1), Duration::from_millis(500));
        assert_eq!(cfg.delay(2), Duration::from_secs(1));
        assert_eq!(cfg.delay(7), Duration::from_secs(30));

        cfg.jitter = true;
        for attempt in 1..=8 {
            let d = cfg.delay(attempt);
            assert!(d >= Duration::from_millis(375));
            assert!(d <= Duration::from_millis(37_500));
        }
    }

    #[tokio::test]
    async fn reconnects_after_drop_and_reports_seq_gap() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Connection 1: send seq 1, then seq 3 (gap), then close.
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Frame::text(r#"{"type":"ready","version":1}"#))
                .await
                .unwrap();
            let _sub = ws.next().await;
            ws.send(Frame::text(
                r#"{"type":"chat.upserted","seq":1,"chatID":"!a","ids":["!a"]}"#,
            ))
            .await
            .unwrap();
            ws.send(Frame::text(
                r#"{"type":"chat.upserted","seq":3,"chatID":"!b","ids":["!b"]}"#,
            ))
            .await
            .unwrap();
            ws.close(None).await.unwrap();

            // Connection 2: accept reconnect and hold open.
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Frame::text(r#"{"type":"ready","version":1}"#))
                .await
                .unwrap();
            let _sub = ws.next().await;
            let _ = ws.next().await;
        });

        let (_tx, rx) = watch::channel(Some(client_for(addr)));
        let (handle, mut events) = EventLoop::spawn_with(rx, test_config());

        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: false })
        ));
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Event(ev)) if matches!(&*ev, WsEvent::ChatUpserted(c) if c.seq == 1)
        ));
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::GapDetected {
                expected: 2,
                got: 3
            })
        ));
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Event(ev)) if matches!(&*ev, WsEvent::ChatUpserted(c) if c.seq == 3)
        ));
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: true })
        ));

        handle.shutdown().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn non_data_events_with_seq_are_not_gaps() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Frame::text(r#"{"type":"ready"}"#)).await.unwrap();
            let _sub = ws.next().await;
            // Real Server numbering: app.state.updated takes seq 2.
            for frame in [
                r#"{"type":"chat.upserted","seq":1,"chatID":"!a","ids":["!a"]}"#,
                r#"{"type":"app.state.updated","seq":2,"appState":{"state":"ready"}}"#,
                r#"{"type":"chat.upserted","seq":3,"chatID":"!a","ids":["!a"]}"#,
                r#"{"type":"chat.upserted","seq":5,"chatID":"!a","ids":["!a"]}"#,
            ] {
                ws.send(Frame::text(frame)).await.unwrap();
            }
            let _ = ws.next().await;
        });

        let (_tx, rx) = watch::channel(Some(client_for(addr)));
        let (handle, mut events) = EventLoop::spawn_with(rx, test_config());

        let mut gaps = Vec::new();
        let mut data_events = 0;
        while data_events < 3 {
            match events.recv().await.unwrap() {
                LiveEvent::GapDetected { expected, got } => gaps.push((expected, got)),
                LiveEvent::Event(ev) if matches!(*ev, WsEvent::ChatUpserted(_)) => {
                    data_events += 1;
                }
                _ => {}
            }
        }
        // Only the real gap (4 missing) is reported, not the app.state event.
        assert_eq!(gaps, vec![(4, 5)]);

        handle.shutdown().await;
        let _ = server.await;
    }

    #[tokio::test]
    async fn switches_immediately_when_client_changes() {
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_a = listener_a.local_addr().unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr_b = listener_b.local_addr().unwrap();

        let accept_once = |listener: TcpListener| {
            tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
                ws.send(Frame::text(r#"{"type":"ready"}"#)).await.unwrap();
                let _sub = ws.next().await;
                let _ = ws.next().await;
            })
        };
        let srv_a = accept_once(listener_a);
        let srv_b = accept_once(listener_b);

        let (tx, rx) = watch::channel(None);
        let (handle, mut events) = EventLoop::spawn_with(rx, test_config());
        let mut state = handle.state();
        assert_eq!(*state.borrow(), ConnectionState::Idle);

        tx.send(Some(client_for(addr_a))).unwrap();
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: false })
        ));

        // Server restarts on a new port: EventLoop swaps immediately.
        tx.send(Some(client_for(addr_b))).unwrap();
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: true })
        ));

        handle.shutdown().await;
        state
            .wait_for(|s| *s == ConnectionState::Stopped)
            .await
            .unwrap();
        let _ = srv_a.await;
        let _ = srv_b.await;
    }

    #[tokio::test]
    async fn pauses_on_auth_failure_until_client_updates() {
        let reject_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reject_addr = reject_listener.local_addr().unwrap();
        let ok_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ok_addr = ok_listener.local_addr().unwrap();

        let reject_srv = tokio::spawn(async move {
            let (tcp, _) = reject_listener.accept().await.unwrap();
            let _ = tokio_tungstenite::accept_hdr_async(
                tcp,
                |_req: &tungstenite::handshake::server::Request,
                 _res: tungstenite::handshake::server::Response| {
                    Err(tungstenite::http::Response::builder()
                        .status(401)
                        .body(Some("unauthorized".to_owned()))
                        .unwrap())
                },
            )
            .await;
        });
        let ok_srv = tokio::spawn(async move {
            let (tcp, _) = ok_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws.send(Frame::text(r#"{"type":"ready"}"#)).await.unwrap();
            let _sub = ws.next().await;
            let _ = ws.next().await;
        });

        let (tx, rx) = watch::channel(Some(client_for(reject_addr)));
        let (handle, mut events) = EventLoop::spawn_with(rx, test_config());
        let mut state = handle.state();

        state
            .wait_for(|s| *s == ConnectionState::AuthRequired)
            .await
            .unwrap();

        // Providing a fresh client wakes it out of AuthRequired.
        tx.send(Some(client_for(ok_addr))).unwrap();
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: false })
        ));

        handle.shutdown().await;
        let _ = reject_srv.await;
        let _ = ok_srv.await;
    }

    #[tokio::test]
    async fn heartbeat_reconnects_on_silent_hang() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            // Connection 1: send `ready`, then stop reading so tungstenite never answers Ping.
            let (tcp, _) = listener.accept().await.unwrap();
            let mut ws1 = tokio_tungstenite::accept_async(tcp).await.unwrap();
            ws1.send(Frame::text(r#"{"type":"ready"}"#)).await.unwrap();
            let _sub = ws1.next().await;

            // Connection 2: accept the heartbeat-triggered reconnect while ws1 is still held open.
            let (tcp2, _) = listener.accept().await.unwrap();
            let mut ws2 = tokio_tungstenite::accept_async(tcp2).await.unwrap();
            ws2.send(Frame::text(r#"{"type":"ready"}"#)).await.unwrap();
            let _sub = ws2.next().await;
            let _ = ws2.next().await;
            drop(ws1);
        });

        let mut cfg = test_config();
        cfg.heartbeat_interval = Duration::from_millis(30);
        cfg.heartbeat_timeout = Duration::from_millis(40);

        let (_tx, rx) = watch::channel(Some(client_for(addr)));
        let (handle, mut events) = EventLoop::spawn_with(rx, cfg);

        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: false })
        ));
        assert!(matches!(
            events.recv().await,
            Some(LiveEvent::Connected { reconnected: true })
        ));

        handle.shutdown().await;
        let _ = server.await;
    }
}
