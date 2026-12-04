use std::time::Duration;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("Invalid TikTok username: {0}")]
    InvalidUniqueId(String),
    #[error("Already connected")]
    AlreadyConnected,
    #[error("Already connecting")]
    AlreadyConnecting,
    #[error("User is offline")]
    UserOffline,
    #[error("Connection timed out")]
    ConnectTimeout,
    #[error("Timed out waiting for WebSocket command")]
    CommandTimeout,
    #[error("HTTP response exceeds configured limit of {limit} bytes")]
    ResponseTooLarge { limit: usize },
    #[error("Operation cancelled")]
    Cancelled,
    #[error("Not connected")]
    NotConnected,
    #[error("Event receiver missed {missed} buffered events")]
    EventLagged { missed: u64 },
    #[error("Timed out waiting for an event")]
    EventReceiveTimeout,
    #[error("[{route}] Invalid request: {message}")]
    InvalidRequest { route: String, message: String },
    #[error("[{route}] Invalid response: {message}")]
    InvalidResponse { route: String, message: String },
    #[error("[{route}] All sources failed:{details}", details = format_causes(.causes))]
    Composite { route: String, causes: Vec<Error> },
    #[error("Invalid schema name: {0}")]
    InvalidSchemaName(String),
    #[error("Failed to decode {schema}: {message}")]
    SchemaDecode { schema: String, message: String },
    #[error("Signing error (HTTP {status}): {message}")]
    SignApi {
        status: u16,
        message: String,
        request_id: Option<String>,
        agent_id: Option<String>,
    },
    #[error("Signing rate limit; retry after {retry_after:?}: {message}")]
    RateLimit {
        retry_after: Duration,
        reset_time_ms: Option<u64>,
        message: String,
        request_id: Option<String>,
        agent_id: Option<String>,
    },
    #[error("Premium feature: {0}")]
    PremiumFeature(String),
    #[error("Authenticated WebSocket: {0}")]
    AuthenticatedWebSocket(String),
    #[error("Signature response is missing tokens")]
    SignatureMissingTokens,
    #[error(transparent)]
    Http(reqwest::Error),
    #[error(transparent)]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Url(#[from] url::ParseError),
    #[error("{0}")]
    Configuration(String),
}
impl From<reqwest::Error> for Error {
    fn from(error: reqwest::Error) -> Self {
        Self::Http(error.without_url())
    }
}

fn format_causes(causes: &[Error]) -> String {
    causes
        .iter()
        .enumerate()
        .map(|(i, error)| format!("\n  {}. {error}", i + 1))
        .collect()
}

impl Error {
    pub fn response(route: &str, message: impl Into<String>) -> Self {
        Self::InvalidResponse {
            route: route.into(),
            message: message.into(),
        }
    }
    pub fn request(route: &str, message: impl Into<String>) -> Self {
        Self::InvalidRequest {
            route: route.into(),
            message: message.into(),
        }
    }
}
