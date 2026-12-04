//! TikTok LIVE connector: HTTP discovery, signing, WebSockets and all upstream schemas.
//!
//! [`TikTokLiveClient`] manages its runtime internally and works from ordinary
//! synchronous Rust code. [`TikTokLiveConnection`] is available for async apps.
//! Subscribe before connecting to retain the initial batch.
//!
//! ```no_run
//! use tiktok_live_connector_rust::{Event, TikTokLiveClient};
//! # fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let mut client = TikTokLiveClient::new("username")?;
//! let mut events = client.subscribe();
//! client.connect()?;
//! while let Some(event) = events.recv()? {
//!     if let Event::Disconnected { .. } = event { break; }
//! }
//! client.disconnect()?;
//! # Ok(()) }
//! ```
#![forbid(unsafe_code)]
pub mod blocking;
pub mod client;
pub mod config;
pub mod cookie;
pub mod error;
pub mod events;
mod http_body;
pub mod legacy;
pub mod processing;
pub mod protocol;
pub mod provider;
pub mod retry;
pub mod web;
pub mod ws;

/// Generated prost messages, retaining the original protobuf package hierarchy.
#[allow(clippy::all)]
pub mod proto {
    pub mod v1 {
        include!(concat!(env!("OUT_DIR"), "/v1/mod.rs"));
    }
    pub mod v2 {
        include!(concat!(env!("OUT_DIR"), "/v2/mod.rs"));
    }
    pub mod v3 {
        include!(concat!(env!("OUT_DIR"), "/v3/mod.rs"));
    }
}

pub use blocking::{EventReceiver, TikTokLiveClient};
pub use client::{ConnectionOptions, ConnectionState, TikTokLiveConnection};
pub use error::{Error, Result};
pub use events::{Event, WebcastEvent};
pub use processing::{ConnectionStats, DeduplicationConfig, EventOptions, MessageProcessor};
pub use prost::Message as ProtobufMessage;
pub use protocol::{DeserializeConfig, deserialize_message, deserialize_websocket_message};
pub use provider::{EulerProvider, SigningProvider};
pub use retry::RetryPolicy;
pub use tokio_util::sync::CancellationToken;
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
