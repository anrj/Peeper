//! Replays a recorded `/v1/ws` session through the public API.
//!
//! `fixtures/ws-session.jsonl` is real Beeper Server 4.3.386 output (one frame
//! per line, personal data replaced): three messages sent from Peeper's account.

use std::collections::HashMap;

use peeper_core::{MessageKey, WsEvent};

const SESSION: &str = include_str!("fixtures/ws-session.jsonl");

fn events() -> Vec<WsEvent> {
    SESSION
        .lines()
        .enumerate()
        .map(|(i, line)| {
            serde_json::from_str(line).unwrap_or_else(|err| panic!("line {}: {err}", i + 1))
        })
        .collect()
}

#[test]
fn every_frame_decodes_to_a_known_event() {
    let events = events();
    assert_eq!(events.len(), 12);
    assert!(matches!(events[0], WsEvent::Ready {}));
    assert!(!events.iter().any(|e| matches!(e, WsEvent::Unknown)));
}

/// Each sent message is upserted twice (local ID, then Matrix event ID),
/// but both copies have the same `MessageKey`.
#[test]
fn duplicate_upserts_share_a_message_key() {
    let mut seen: HashMap<MessageKey, usize> = HashMap::new();
    for event in events() {
        if let WsEvent::MessageUpserted(change) = event {
            for message in &change.entries {
                *seen.entry(message.key()).or_default() += 1;
            }
        }
    }

    assert_eq!(seen.len(), 3);
    assert!(seen.values().all(|&count| count == 2));
}
