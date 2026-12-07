//! Typed IDs prevent mixing chat, message, and sort-key strings.
//!
//! [`MessageId`] is per-install; store [`MessageKey`] instead. [`SortKey`]
//! compares digit-only keys by length, then lexically.

use std::cmp::Ordering;
use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ChatId(String);

/// Per-install message ID for API paths. Store [`MessageKey`] instead.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize)]
#[serde(transparent)]
pub struct MessageId(String);

/// Message position within a chat. Digit-only keys sort by length, then
/// lexically; other strings sort after them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SortKey(String);

/// Stable message identity for storage, ordered by chat and sort key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct MessageKey {
    pub chat_id: ChatId,
    pub sort_key: SortKey,
}

macro_rules! string_id {
    ($($name:ident),*) => {$(
        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    )*};
}

string_id!(ChatId, MessageId, SortKey);

impl SortKey {
    fn rank(&self) -> (bool, usize) {
        let is_number = !self.0.is_empty() && self.0.bytes().all(|b| b.is_ascii_digit());
        if is_number {
            (false, self.0.len())
        } else {
            (true, 0)
        }
    }
}

impl Ord for SortKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rank()
            .cmp(&other.rank())
            .then_with(|| self.0.cmp(&other.0))
    }
}

impl PartialOrd for SortKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sort_keys_compare_as_numbers() {
        let mut keys: Vec<SortKey> = ["34987", "999", "1000", "34988", "x"]
            .into_iter()
            .map(SortKey::new)
            .collect();
        keys.sort();

        let sorted: Vec<&str> = keys.iter().map(SortKey::as_str).collect();
        assert_eq!(sorted, ["999", "1000", "34987", "34988", "x"]);
    }
}
