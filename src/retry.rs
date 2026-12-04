//! Explicit bounded reconnect supervision; never retries chat writes.
use crate::{ConnectionState, Error, Event, Result, TikTokLiveConnection};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct RetryPolicy {
    /// Total attempts per connection/reconnection cycle, including the first.
    pub max_attempts: u32,
    pub initial_delay: Duration,
    pub max_delay: Duration,
}
impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
        }
    }
}
impl RetryPolicy {
    fn validate(&self) -> Result<()> {
        if self.max_attempts == 0
            || self.initial_delay.is_zero()
            || self.max_delay < self.initial_delay
        {
            return Err(Error::Configuration(
                "Retry policy requires attempts > 0 and 0 < initial_delay <= max_delay".into(),
            ));
        }
        Ok(())
    }
    fn delay(&self, attempt: u32, error: &Error) -> Duration {
        let backoff = self
            .initial_delay
            .saturating_mul(2u32.saturating_pow(attempt.saturating_sub(1)))
            .min(self.max_delay);
        // Provider retry-after is a minimum, even if above our backoff cap.
        if let Error::RateLimit { retry_after, .. } = error {
            backoff.max(*retry_after)
        } else {
            backoff
        }
    }
}
impl Error {
    /// Whether a new connection attempt may succeed without changing credentials/configuration.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::ConnectTimeout | Self::CommandTimeout | Self::RateLimit { .. } => true,
            Self::Http(error) => {
                error.is_timeout()
                    || error.is_connect()
                    || error
                        .status()
                        .is_some_and(|s| s.is_server_error() || s.as_u16() == 429)
            }
            Self::SignApi { status, .. } => *status >= 500 || *status == 429,
            Self::Composite { causes, .. } => {
                !causes.is_empty() && causes.iter().any(Self::is_retryable)
            }
            Self::WebSocket(error) => matches!(
                error,
                tokio_tungstenite::tungstenite::Error::Io(_)
                    | tokio_tungstenite::tungstenite::Error::ConnectionClosed
                    | tokio_tungstenite::tungstenite::Error::AlreadyClosed
                    | tokio_tungstenite::tungstenite::Error::Protocol(_)
            ),
            _ => false,
        }
    }
}
impl TikTokLiveConnection {
    /// Retry transient setup failures with bounded exponential backoff.
    pub async fn connect_with_retry(
        &mut self,
        room_id: Option<&str>,
        policy: &RetryPolicy,
        cancel: &CancellationToken,
    ) -> Result<ConnectionState> {
        policy.validate()?;
        for attempt in 1..=policy.max_attempts {
            match self.connect_with_cancellation(room_id, cancel).await {
                Ok(state) => return Ok(state),
                Err(error) if error.is_retryable() && attempt < policy.max_attempts => {
                    let delay = policy.delay(attempt, &error);
                    tokio::select! {biased;_=cancel.cancelled()=>return Err(Error::Cancelled),_=tokio::time::sleep(delay)=>{}}
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("validated nonempty attempts")
    }

    /// Supervise a read-only event connection until cancellation or stream end.
    /// Subscribe separately before calling. Unexpected disconnects consume a
    /// bounded recovery budget; successful short-lived reconnects do not reset it.
    pub async fn run_with_reconnect(
        &mut self,
        policy: &RetryPolicy,
        cancel: &CancellationToken,
    ) -> Result<()> {
        policy.validate()?;
        let mut events = self.subscribe();
        let mut recoveries = 0;
        loop {
            match self.connect_with_retry(None, policy, cancel).await {
                Ok(_) => {}
                Err(Error::Cancelled) => return Ok(()),
                Err(error) => return Err(error),
            }
            let disconnected = loop {
                tokio::select! {
                    biased;
                    _=cancel.cancelled()=>{self.disconnect().await?;return Ok(());},
                    event=events.recv()=>match event {
                        Ok(Event::Webcast {event:crate::WebcastEvent::StreamEnd,..})=>{self.disconnect().await?;return Ok(());},
                        Ok(Event::Disconnected {code,reason})=>break (code,reason),
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))=>{
                            // State is authoritative if event consumers lagged.
                            if !self.is_connected() {if self.state().stream_ended {self.disconnect().await?;return Ok(());}break (1006,"Supervisor event buffer lagged".into());}
                        },
                        Err(tokio::sync::broadcast::error::RecvError::Closed)=>return Err(Error::NotConnected),
                        _=>{}
                    }
                }
            };
            self.disconnect().await?;
            recoveries += 1;
            if recoveries >= policy.max_attempts {
                return Err(Error::response(
                    "reconnect",
                    format!(
                        "Recovery budget exhausted after {} disconnects: {} ({})",
                        recoveries, disconnected.1, disconnected.0
                    ),
                ));
            }
            if matches!(disconnected.0, 1008 | 4001 | 4003) {
                return Err(Error::response(
                    "reconnect",
                    format!(
                        "Server rejected connection: {} ({})",
                        disconnected.1, disconnected.0
                    ),
                ));
            }
            let delay = policy.delay(recoveries, &Error::ConnectTimeout);
            tokio::select! {biased;_=cancel.cancelled()=>return Ok(()),_=tokio::time::sleep(delay)=>{}}
        }
    }
}
