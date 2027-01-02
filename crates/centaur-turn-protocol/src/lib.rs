//! Codex app-server notifications shared by Brain and the CLI adapters.
//! Process management, provider clients and sandbox state live in the adapters.

mod error;
mod event;
pub mod protocol;
pub mod turn;
mod util;
pub mod wire;

pub use error::{Error, bounded_message, json_error_diagnostic};
pub use event::{NormalizedContent, NormalizedEvent, NormalizedTokenUsage, NormalizedToolResult};
pub use turn::{BridgeConfig, CodexTurnNormalizer};
pub use util::{absolute_path, stable_id};
pub use wire::{notification_to_jsonrpc, notification_to_wire_value};

type Result<T> = std::result::Result<T, Error>;
