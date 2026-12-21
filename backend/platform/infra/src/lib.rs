//! Infrastructure adapters for persistence, system clock, and external runtimes.

mod clock;
mod sqlite;

pub use clock::SystemClock;
pub use sqlite::SqliteStorage;
