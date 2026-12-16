use std::ops::DerefMut;
use std::path::Path;

use anyhow::Result;
use r2d2_sqlite::SqliteConnectionManager;

use hotpot_core::db::{Database, init};

#[derive(Clone)]
pub struct Pool(r2d2::Pool<SqliteConnectionManager>);

impl Pool {
    /// Open an existing database, fail if it doesn't exist
    pub fn open(path: &Path) -> Result<Self> {
        if !path.exists() {
            anyhow::bail!("database does not exist: {}", path.display());
        }

        Self::new(path)
    }

    pub fn new(path: &Path) -> Result<Self> {
        let manager = SqliteConnectionManager::file(path).with_init(|conn| {
            conn.pragma_update(None, "synchronous", "OFF")?;
            Ok(())
        });

        Self::from_connection(manager)
    }

    pub fn memory() -> Result<Self> {
        let manager = SqliteConnectionManager::memory();
        Self::from_connection(manager)
    }

    fn from_connection(manager: SqliteConnectionManager) -> Result<Self> {
        let pool = r2d2::Pool::new(manager)?;
        init(&mut *pool.get()?)?;
        Ok(Pool(pool))
    }
}

impl Database for Pool {
    fn connection(&self) -> Result<impl DerefMut<Target = rusqlite::Connection> + '_> {
        let conn = self.0.get()?;
        Ok(conn)
    }
}
