//! `peeper-dev`: try `peeper-core` against a running Beeper Server or Desktop.
//!
//! Uses `anyhow` for errors: a binary only reports them, so one error type
//! with added context is enough. Returning it from `main` prints the whole
//! cause chain.

use std::env;
use std::pin::pin;

use anyhow::{Context, Result};
use peeper_core::model::{ChatsQuery, MessagesQuery};
use peeper_core::{
    BeeperClient, ChatId, DEFAULT_SERVER_URL, EventLoop, LiveEvent, Secret, WsEvent,
};
use peeper_server::{Installed, Paths, ServerState, ServerSupervisor, ensure_installed};
use tokio::sync::watch;

const USAGE: &str = "\
peeper-dev: try peeper-core against a running Beeper Server or Desktop

ENV:
  BEEPER_URL    defaults to the Peeper server URL (http://127.0.0.1:23380)
  BEEPER_TOKEN  bearer token; every command except `info` needs it
                (`setup` works without one only before the server is signed in)

COMMANDS:
  server install   reuse an installed Beeper Server or download it
  server run       install if needed, start it, wait for Ctrl+C, stop it
  info
  setup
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
        _ => {}
    }
    let client = BeeperClient::new(&base_url, token.map(Secret::new))
        .with_context(|| format!("BEEPER_URL={base_url}"))?;

    match args.as_slice() {
        ["info"] => info(&client).await,
        ["setup"] => {
            println!("{:#?}", client.setup_state().await?);
            Ok(())
        }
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
    let (events_loop, mut events) = EventLoop::spawn(rx);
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
