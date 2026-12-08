use peeper_core::Secret;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde::Deserialize;

use crate::{Paths, Result};

/// The account token the Server saved at sign-in (`index.db`, `key_values['beeperState']`).
///
/// `None` when it hasn't signed in. Call it while the Server runs: its database is in
/// WAL mode, and a read-only open needs the `-shm` file the Server keeps.
pub fn stored_token(paths: &Paths) -> Result<Option<Secret>> {
    #[derive(Deserialize)]
    struct BeeperState {
        access_token: Option<String>,
    }

    let db = paths.data_dir().join("index.db");
    if !db.exists() {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(
        &db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let state: Option<String> = conn
        .query_row(
            "SELECT value FROM key_values WHERE key = 'beeperState'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    let Some(state) = state else {
        return Ok(None);
    };
    let state: BeeperState = serde_json::from_str(&state)?;
    Ok(state
        .access_token
        .filter(|token| !token.is_empty())
        .map(Secret::new))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths_with(state: Option<&str>) -> Paths {
        let root = std::env::temp_dir().join(format!(
            "peeper-token-{}-{}",
            std::process::id(),
            state.map_or(0, str::len)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let paths = Paths::new(&root);
        std::fs::create_dir_all(paths.data_dir()).unwrap();
        let conn = Connection::open(paths.data_dir().join("index.db")).unwrap();
        conn.execute(
            "CREATE TABLE key_values (key TEXT PRIMARY KEY, value TEXT)",
            [],
        )
        .unwrap();
        if let Some(state) = state {
            conn.execute("INSERT INTO key_values VALUES ('beeperState', ?1)", [state])
                .unwrap();
        }
        paths
    }

    #[test]
    fn reads_the_saved_token() {
        let paths = paths_with(Some(
            r#"{"access_token":"syt_x","user_id":"@a:beeper.com"}"#,
        ));
        let token = stored_token(&paths).unwrap().unwrap();
        assert_eq!(token.expose(), "syt_x");
        std::fs::remove_dir_all(&paths.root).unwrap();
    }

    #[test]
    fn signed_out_has_no_token() {
        let paths = paths_with(None);
        assert!(stored_token(&paths).unwrap().is_none());
        std::fs::remove_dir_all(&paths.root).unwrap();

        let missing = Paths::new(std::env::temp_dir().join("peeper-token-missing"));
        assert!(stored_token(&missing).unwrap().is_none());
    }
}
