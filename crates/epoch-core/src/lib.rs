//! EpochFS core domain contracts, SQLite WAL storage engine, CAS, and recovery primitives.

pub const SCHEMA_SQL: &str = include_str!("schema.sql");
pub const SCHEMA_VERSION: u32 = 1;

// Contract modules (`contract_zone`)
pub mod traits;
pub mod types;

// Member A core implementation modules (`zone_a`)
pub mod cas;
pub mod concurrency;
pub mod epoch_dag;
pub mod fault_point;
pub mod recovery;
pub mod restore_fork;
pub mod wal_store;
