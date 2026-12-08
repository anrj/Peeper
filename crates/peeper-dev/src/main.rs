//! `peeper-dev`: try `peeper-core` against a running Beeper Server or Desktop.
//!
//! Uses `anyhow` for errors: a binary only reports them, so one error type
//! with added context is enough. Returning it from `main` prints the whole
//! cause chain.

use std::env;
use std::io::Write as _;
use std::pin::pin;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use peeper_core::model::{
    ChatsQuery, MessagesQuery, SetupState, SignInResult, VerificationDirection, VerificationState,
};
use peeper_core::{
    BeeperClient, ChatId, ChatSnapshot, DEFAULT_SERVER_URL, EventLoop, InboxSnapshot, LiveEvent,
    Secret, Store, WsEvent,
};
use peeper_server::{
    Installed, Paths, ServerState, ServerSupervisor, ensure_installed, stored_token,
};
use tokio::sync::{mpsc, watch};

const USAGE: &str = "\
peeper-dev: try peeper-core against a running Beeper Server or Desktop

ENV:
  BEEPER_URL    defaults to the Peeper server URL (http://127.0.0.1:23380)
  BEEPER_TOKEN  bearer token; every command except `info` needs it
  (`server *` and `setup` use Peeper's own Server and ignore both)

COMMANDS:
  server install   reuse an installed Beeper Server or download it
  server run       install if needed, start it, wait for Ctrl+C, stop it
  setup            start the Server, sign in and verify if needed, list chats, watch
  inbox [chat_id]  run Store live (prints badge, inbox, and optional open chat)
  info
  accounts
  chats [limit]
  messages <chat_id>
  send <chat_id> <text>
  watch";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();

    let base_url = env::var("BEEPER_URL").unwrap_or_else(|_| DEFAULT_SERVER_URL.to_owned());
    let token = env::var("BEEPER_TOKEN").ok().filter(|t| !t.is_empty());
    match args.as_slice() {
        ["server", "install"] => return server_install().await.map(|_| ()),
        ["server", "run"] => return server_run().await,
        ["setup"] => return setup().await,
        ["inbox"] => return inbox(&base_url, token, None).await,
        ["inbox", chat] => return inbox(&base_url, token, Some(ChatId::new(*chat))).await,
        _ => {}
    }
    let client = BeeperClient::new(&base_url, token.map(Secret::new))
        .with_context(|| format!("BEEPER_URL={base_url}"))?;

    match args.as_slice() {
        ["info"] => info(&client).await,
        ["accounts"] => accounts(&client).await,
        ["chats"] => chats(&client, 25).await,
        ["chats", limit] => {
            let limit = limit
                .parse()
                .context("chats: limit must be a whole number")?;
            chats(&client, limit).await
        }
        ["messages", chat] => messages(&client, &ChatId::new(*chat)).await,
        ["send", chat, text] => send(&client, &ChatId::new(*chat), text).await,
        ["watch"] => watch(&client).await,
        _ => {
            eprintln!("{USAGE}");
            Ok(())
        }
    }
}

async fn server_install() -> Result<(Paths, Installed)> {
    let paths = Paths::default_location()?;
    let http = reqwest::Client::new();
    let mut last_percent = None;
    let installed = ensure_installed(&http, &paths, |done, total| {
        if let Some(total) = total.filter(|&t| t > 0) {
            let percent = done * 100 / total;
            if last_percent != Some(percent) && percent % 10 == 0 {
                println!("downloading Beeper Server: {percent}%");
                last_percent = Some(percent);
            }
        }
    })
    .await
    .context("installing Beeper Server")?;
    println!(
        "Beeper Server {} at {}",
        installed.version,
        installed.executable.display()
    );
    Ok((paths, installed))
}

async fn server_run() -> Result<()> {
    let (paths, _installed) = server_install().await?;
    let supervisor = ServerSupervisor::spawn(paths.clone());
    let mut state = supervisor.state();
    let mut ctrl_c = pin!(tokio::signal::ctrl_c());
    println!(
        "supervising Beeper Server (Ctrl+C to stop, log: {})",
        paths.log_file().display()
    );

    loop {
        let current = state.borrow_and_update().clone();
        match current {
            ServerState::Starting => println!("server: starting..."),
            ServerState::Running { base_url } => {
                println!("server: running at {base_url}");
                if let Ok(client) = BeeperClient::new(&base_url, None)
                    && let Ok(setup) = client.setup_state().await
                {
                    println!("setup: {setup:?}");
                }
            }
            ServerState::Retrying {
                attempt,
                retry_in,
                last_error,
            } => {
                println!("server: {last_error}; retry #{attempt} in {retry_in:?}");
            }
            ServerState::Failed { error } => println!("server: failed: {error}"),
            ServerState::Stopped => break,
        }

        tokio::select! {
            _ = &mut ctrl_c => break,
            changed = state.changed() => {
                if changed.is_err() {
                    break;
                }
            }
        }
    }

    supervisor.shutdown().await;
    println!("stopped");
    Ok(())
}

async fn setup() -> Result<()> {
    let (paths, _installed) = server_install().await?;
    let supervisor = ServerSupervisor::spawn(paths.clone());
    println!(
        "starting Beeper Server (log: {})",
        paths.log_file().display()
    );

    let result = tokio::select! {
        result = setup_and_watch(&supervisor, &paths) => result,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };
    supervisor.shutdown().await;
    println!("stopped");
    result
}

async fn setup_and_watch(supervisor: &ServerSupervisor, paths: &Paths) -> Result<()> {
    let base_url = supervisor
        .wait_running()
        .await
        .context("Beeper Server did not start; see its log")?;
    let mut input = stdin_lines();

    let token = match stored_token(paths).context("reading the Server's saved token")? {
        Some(token)
            if BeeperClient::new(&base_url, Some(token.clone()))?
                .token_accepted()
                .await? =>
        {
            println!("signed in (token saved by the Server)");
            token
        }
        Some(_) => {
            println!("the Server's saved token was rejected; signing in again");
            sign_in(&base_url, paths, &mut input).await?
        }
        None => sign_in(&base_url, paths, &mut input).await?,
    };
    let client = BeeperClient::new(&base_url, Some(token.clone()))?;
    finish_setup(&client, &mut input).await?;

    chats(&client, 10).await?;
    let (_token_tx, token_rx) = watch::channel(Some(token));
    watch_clients(supervisor.clients(token_rx)).await
}

async fn sign_in(
    base_url: &str,
    paths: &Paths,
    input: &mut mpsc::UnboundedReceiver<String>,
) -> Result<Secret> {
    let client = BeeperClient::new(base_url, None)?;
    let start = client.setup_start().await?;
    let email = prompt(input, "Beeper email: ").await?;
    client
        .setup_send_email(&start.setup_request_id, &email)
        .await?;
    let code = prompt(input, "code from the email: ").await?;
    let credentials = match client
        .setup_submit_code(&start.setup_request_id, &code)
        .await?
    {
        SignInResult::SignedIn { matrix, .. } => matrix,
        SignInResult::RegistrationRequired { .. } => {
            bail!("no Beeper account for this email; create one in a Beeper app first")
        }
    };
    println!("signed in as {}", credentials.identity.user_id);

    // Peeper relies on the Server saving this token; check that it does.
    let saved = stored_token(paths)?;
    let same = saved
        .as_ref()
        .map(|saved| saved.expose() == credentials.access_token.expose());
    println!("Server saved the same token: {same:?}");
    Ok(credentials.access_token)
}

/// Drives `/v1/app/setup` from signed in to `Ready`.
async fn finish_setup(
    client: &BeeperClient,
    input: &mut mpsc::UnboundedReceiver<String>,
) -> Result<()> {
    let mut last = None;
    // Secrets arrive from the other device after verifying; ask for the
    // recovery key only if they don't come.
    let mut verified_at = None;
    loop {
        let state = client.setup_state().await?.state;
        if last.as_ref() != Some(&state) {
            println!("setup: {state:?}");
        }
        match state {
            SetupState::Ready => return Ok(()),
            SetupState::NeedsVerification => {
                verify(client, input).await?;
                verified_at = Some(tokio::time::Instant::now());
            }
            SetupState::NeedsSecrets => match verified_at {
                Some(at) if at.elapsed() < Duration::from_secs(30) => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Some(_) => {
                    let key = prompt(input, "secrets didn't arrive; recovery key: ").await?;
                    client.setup_verify_recovery_key(&key).await?;
                    verified_at = None;
                }
                None => {
                    verify(client, input).await?;
                    verified_at = Some(tokio::time::Instant::now());
                }
            },
            SetupState::NeedsCrossSigningSetup => {
                bail!("set up encryption in a Beeper app first, then rerun")
            }
            SetupState::NeedsLogin => bail!("the Server signed out during setup"),
            SetupState::Initializing | SetupState::NeedsFirstSync | SetupState::Unknown => {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
        last = Some(state);
    }
}

async fn verify(client: &BeeperClient, input: &mut mpsc::UnboundedReceiver<String>) -> Result<()> {
    let choice = prompt(
        input,
        "verify with [e]mojis on another device or a [r]ecovery key? ",
    )
    .await?;
    if choice.to_lowercase().starts_with('r') {
        let key = prompt(input, "recovery key: ").await?;
        client.setup_verify_recovery_key(&key).await?;
        return Ok(());
    }

    let incoming = client.setup_verifications().await?.into_iter().find(|v| {
        v.direction == Some(VerificationDirection::Incoming)
            && v.available_actions.iter().any(|a| a == "accept")
    });
    let update = if let Some(incoming) = incoming {
        println!("accepting the request from your other device");
        client.setup_verification_accept(&incoming.id).await?
    } else {
        println!("accept the verification request in Beeper on another device");
        client.setup_request_verification().await?
    };
    let id = update
        .verification
        .context("the Server started no verification")?
        .id;

    let result = compare_emojis(client, &id, input).await;
    if result.is_err() {
        let _ = client.setup_verification_cancel(&id).await;
    }
    result
}

async fn compare_emojis(
    client: &BeeperClient,
    id: &str,
    input: &mut mpsc::UnboundedReceiver<String>,
) -> Result<()> {
    let (mut started, mut confirmed) = (false, false);
    let mut last_state = None;
    loop {
        let update = client.setup_verification(id).await?;
        if update.session.state != SetupState::NeedsVerification {
            return Ok(());
        }
        let verification = update
            .verification
            .context("the verification disappeared")?;
        if last_state.as_ref() != Some(&verification.state) {
            println!("verification: {:?}", verification.state);
            last_state = Some(verification.state.clone());
        }
        let can = |action: &str| verification.available_actions.iter().any(|a| a == action);

        if !confirmed && can("sas.confirm") && verification.sas.is_some() {
            let sas = verification.sas.context("no emojis to compare")?;
            println!("emojis: {}", sas.emojis);
            if let Some(decimals) = sas.decimals {
                println!("numbers: {decimals}");
            }
            let answer = prompt(input, "same on the other device? [y/N] ").await?;
            if !answer.eq_ignore_ascii_case("y") {
                bail!("the emojis did not match");
            }
            client.setup_sas_confirm(id).await?;
            confirmed = true;
            println!("confirmed; waiting for the other device");
            continue;
        }

        match verification.state {
            VerificationState::Ready if !started && can("sas.start") => {
                started = true;
                match client.setup_sas_start(id).await {
                    Ok(_) => continue,
                    // The other device (e.g. Beeper Mobile) often starts SAS
                    // immediately on approve; if it beat us, keep polling.
                    Err(peeper_core::Error::Api { message, .. })
                        if message.contains("not in ready state") =>
                    {
                        continue;
                    }
                    Err(err) => return Err(err.into()),
                }
            }
            VerificationState::Done => return Ok(()),
            VerificationState::Cancelled | VerificationState::Error => {
                bail!("verification ended: {:?}", verification.state)
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Lines from stdin, read on a plain thread: tokio's stdin would keep the
/// runtime from shutting down while a read is pending.
fn stdin_lines() -> mpsc::UnboundedReceiver<String> {
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lines() {
            let Ok(line) = line else { break };
            if tx.send(line.trim().to_owned()).is_err() {
                break;
            }
        }
    });
    rx
}

async fn prompt(input: &mut mpsc::UnboundedReceiver<String>, question: &str) -> Result<String> {
    print!("{question}");
    std::io::stdout().flush()?;
    input.recv().await.context("stdin closed")
}

async fn info(client: &BeeperClient) -> Result<()> {
    let info = client.info().await?;
    println!(
        "{} {}: {} at {}",
        info.app.name, info.app.version, info.server.status, info.server.base_url
    );
    Ok(())
}

async fn accounts(client: &BeeperClient) -> Result<()> {
    for account in client.accounts().await? {
        let name = account
            .user
            .full_name
            .as_deref()
            .unwrap_or(&account.user.id);
        println!(
            "{:<36}  {:<12}  {:?}  {name}",
            account.account_id,
            account.network.as_deref().unwrap_or("-"),
            account.status,
        );
    }
    Ok(())
}

async fn chats(client: &BeeperClient, limit: u32) -> Result<()> {
    let query = ChatsQuery {
        limit: Some(limit),
        ..Default::default()
    };
    let page = client.list_chats(&query).await?;
    for chat in page.items {
        let preview = chat
            .preview
            .as_ref()
            .and_then(|m| m.text.as_deref())
            .unwrap_or("")
            .replace('\n', " ");
        println!(
            "[unread:{:>2}] {:<10} {:<24} | {preview} ({})",
            chat.unread_count, chat.network, chat.title, chat.id,
        );
    }
    if page.has_more {
        println!("-- more available --");
    }
    Ok(())
}

async fn messages(client: &BeeperClient, chat: &ChatId) -> Result<()> {
    let page = client
        .list_messages(chat, &MessagesQuery::default())
        .await?;
    for msg in page.items {
        let sender = msg.sender_name.as_deref().unwrap_or(&msg.sender_id);
        let text = msg.text.as_deref().unwrap_or("<non-text>");
        println!(
            "{} [sortKey={}] {sender}: {text}",
            msg.timestamp, msg.sort_key
        );
    }
    Ok(())
}

async fn send(client: &BeeperClient, chat: &ChatId, text: &str) -> Result<()> {
    let sent = client.send_message(chat, text, None).await?;
    println!(
        "queued in {} (pending ID {})",
        sent.chat_id, sent.pending_message_id
    );
    Ok(())
}

async fn watch(client: &BeeperClient) -> Result<()> {
    println!("connecting to {} (Ctrl+C to stop)", client.ws_url()?);
    let (_tx, rx) = watch::channel(Some(client.clone()));
    watch_clients(rx).await
}

async fn watch_clients(clients: watch::Receiver<Option<BeeperClient>>) -> Result<()> {
    let (events_loop, mut events) = EventLoop::spawn(clients.clone());
    let mut state = events_loop.state();
    let mut ctrl_c = pin!(tokio::signal::ctrl_c());

    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            changed = state.changed() => {
                if changed.is_err() {
                    break;
                }
                println!("state: {:?}", *state.borrow());
            }
            item = events.recv() => {
                let Some(item) = item else { break };
                match item {
                    LiveEvent::Connected { reconnected } => {
                        println!(
                            "{}",
                            if reconnected {
                                "reconnected (resync needed)"
                            } else {
                                "connected and subscribed"
                            }
                        );
                    }
                    LiveEvent::GapDetected { expected, got } => {
                        println!("seq gap: expected {expected}, got {got} (resync needed)");
                    }
                    // Chat events only carry IDs, so fetch the chat to see what changed.
                    LiveEvent::Event(ev) => match *ev {
                        WsEvent::ChatUpserted(changed) => {
                            let Some(client) = clients.borrow().clone() else { continue };
                            let chat = client
                                .get_chat(&changed.chat_id)
                                .await
                                .with_context(|| format!("fetching chat {}", changed.chat_id))?;
                            println!(
                                "seq={} chat upserted: {} (unread {})",
                                changed.seq, chat.title, chat.unread_count
                            );
                        }
                        WsEvent::MessageUpserted(change) => {
                            for msg in change.entries {
                                println!(
                                    "seq={} message upserted in {}: sortKey={}",
                                    change.seq, change.chat_id, msg.sort_key
                                );
                            }
                        }
                        other => println!("{other:?}"),
                    },
                }
            }
        }
    }

    events_loop.shutdown().await;
    Ok(())
}

async fn inbox(base_url: &str, env_token: Option<String>, open_chat: Option<ChatId>) -> Result<()> {
    if let Some(token) = env_token {
        let client = BeeperClient::new(base_url, Some(Secret::new(token)))
            .with_context(|| format!("BEEPER_URL={base_url}"))?;
        let (_tx, rx) = watch::channel(Some(client));
        return run_inbox_store(rx, open_chat).await;
    }

    let (paths, _installed) = server_install().await?;
    let supervisor = ServerSupervisor::spawn(paths.clone());
    println!(
        "starting Beeper Server (log: {})",
        paths.log_file().display()
    );

    let result = async {
        let base_url = supervisor
            .wait_running()
            .await
            .context("Beeper Server did not start; see its log")?;
        let token = stored_token(&paths)
            .context("reading the Server's saved token")?
            .context("not signed in; run `peeper-dev setup` first")?;
        if !BeeperClient::new(&base_url, Some(token.clone()))?
            .token_accepted()
            .await?
        {
            bail!("the Server's saved token was rejected; run `peeper-dev setup` first");
        }
        let (_token_tx, token_rx) = watch::channel(Some(token));
        run_inbox_store(supervisor.clients(token_rx), open_chat).await
    }
    .await;

    supervisor.shutdown().await;
    println!("stopped");
    result
}

async fn run_inbox_store(
    clients: watch::Receiver<Option<BeeperClient>>,
    open_chat: Option<ChatId>,
) -> Result<()> {
    let store = Store::spawn(clients);
    let mut inbox_rx = store.inbox();
    let mut chat_rx = match open_chat {
        Some(chat_id) => Some(store.open_chat(chat_id).await?),
        None => None,
    };

    print_inbox_snapshot(&inbox_rx.borrow());
    if let Some(rx) = &chat_rx {
        print_chat_snapshot(&rx.borrow());
    }

    let mut ctrl_c = pin!(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            changed = inbox_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                print_inbox_snapshot(&inbox_rx.borrow());
            }
            changed = async {
                match &mut chat_rx {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => {
                if changed.is_err() {
                    break;
                }
                if let Some(rx) = &chat_rx {
                    print_chat_snapshot(&rx.borrow());
                }
            }
        }
    }

    store.shutdown().await;
    Ok(())
}

fn print_inbox_snapshot(snap: &InboxSnapshot) {
    let app = snap
        .app_state
        .as_ref()
        .map_or("None".to_owned(), |s| format!("{:?}", s.state));
    println!(
        "\n--- inbox: badge={} chats={} conn={:?} app={app} syncing={} ---",
        snap.total_unread,
        snap.chats.len(),
        snap.connection,
        snap.syncing,
    );
    if let Some(err) = &snap.last_error {
        println!("  error: {err}");
    }
    for chat in snap.chats.iter().take(15) {
        let mut flags = String::new();
        if chat.is_pinned {
            flags.push('P');
        }
        if chat.is_muted {
            flags.push('M');
        }
        if chat.is_low_priority {
            flags.push('L');
        }
        if chat.is_archived {
            flags.push('A');
        }
        let preview = chat
            .preview
            .as_ref()
            .and_then(|m| m.text.as_deref())
            .unwrap_or("")
            .replace('\n', " ");
        println!(
            "  [{:>2} {:<4}] {:<10} {:<24} | {preview} ({})",
            chat.unread_count, flags, chat.network, chat.title, chat.id,
        );
    }
}

fn print_chat_snapshot(snap: &ChatSnapshot) {
    println!(
        "\n--- chat {} (messages={}, pending={}, loading={}, has_more={}) ---",
        snap.chat_id,
        snap.messages.len(),
        snap.pending.len(),
        snap.loading,
        snap.has_more,
    );
    if let Some(err) = &snap.last_error {
        println!("  error: {err}");
    }
    let start = snap.messages.len().saturating_sub(10);
    for msg in &snap.messages[start..] {
        let sender = msg.sender_name.as_deref().unwrap_or(&msg.sender_id);
        let text = msg.text.as_deref().unwrap_or("<non-text>");
        let reactions = if msg.reactions.is_empty() {
            String::new()
        } else {
            let keys: Vec<&str> = msg
                .reactions
                .iter()
                .map(|r| r.reaction_key.as_str())
                .collect();
            format!(" [{}]", keys.join(" "))
        };
        println!("  [{}] {sender}: {text}{reactions}", msg.sort_key);
    }
    for p in &snap.pending {
        let status = p.failed.as_deref().unwrap_or("sending...");
        println!("  [pending:{}] ({status}) {}", p.local_id, p.text);
    }
}
