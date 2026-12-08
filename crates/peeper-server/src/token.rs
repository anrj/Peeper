use peeper_core::Secret;
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use crate::{Paths, Result};

/// The account token Beeper Server saved at sign-in (`data/account.db`, `account.access_token`).
///
/// `None` when it hasn't signed in. Call it while the Server runs: its database is in
/// WAL mode, and a read-only open needs the `-shm` file the Server keeps.
pub fn stored_token(paths: &Paths) -> Result<Option<Secret>> {
    let db = paths.data_dir().join("account.db");
    if !db.exists() {
        return Ok(None);
    }
    let conn = Connection::open_with_flags(
        &db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let has_table: bool = conn
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'account'",
            [],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !has_table {
        return Ok(None);
    }
    let token: Option<String> = conn
        .query_row("SELECT access_token FROM account LIMIT 1", [], |row| {
            row.get(0)
        })
        .optional()?;
    Ok(token.filter(|t| !t.is_empty()).map(Secret::new))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths_with(token: Option<&str>) -> Paths {
        let root = std::env::temp_dir().join(format!(
            "peeper-token-{}-{}",
            std::process::id(),
            token.map_or(0, str::len)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let paths = Paths::new(&root);
        std::fs::create_dir_all(paths.data_dir()).unwrap();
        let conn = Connection::open(paths.data_dir().join("account.db")).unwrap();
        conn.execute(
            "CREATE TABLE account (
                user_id      TEXT PRIMARY KEY NOT NULL,
                device_id    TEXT NOT NULL,
                access_token TEXT NOT NULL,
                homeserver   TEXT NOT NULL
            ) WITHOUT ROWID",
            [],
        )
        .unwrap();
        if let Some(token) = token {
            conn.execute(
                "INSERT INTO account VALUES ('@a:beeper.com', 'DEV1', ?1, 'https://matrix.beeper.com')",
                [token],
            )
            .unwrap();
        }
        paths
    }

    #[test]
    fn reads_the_saved_token() {
        let paths = paths_with(Some("syt_x"));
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
