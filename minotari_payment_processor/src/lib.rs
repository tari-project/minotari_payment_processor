pub mod api;
pub mod config;
pub mod db;
pub mod utils;
pub mod workers;

pub const MAX_BATCH_SIZE: usize = 100;

/// Fee buffer (in MicroMinotari) reserved per batch when locking wallet UTXOs.
pub const FEE_BUFFER_AMOUNT: i64 = 200_000;

/// Maximum cumulative payment amount (in MicroMinotari) allowed in a single batch so that
/// `payment_total + FEE_BUFFER_AMOUNT` never overflows `i64`.
pub const MAX_BATCH_PAYMENT_AMOUNT: i64 = i64::MAX - FEE_BUFFER_AMOUNT;
