use crate::{Error, Result, config::StringMap, protocol::ProtoMessageFetchResult};
use async_trait::async_trait;
use prost::Message;
use reqwest::{Client, Method, Response};
use serde_json::{Value, json};
use std::time::Duration;

pub const LIBRARY_IDENTITY: &str = "ttlive-rust";

#[derive(Clone, Default)]
pub struct AuthContext {
    pub cookie: String,
    pub oauth_token: Option<String>,
}
impl std::fmt::Debug for AuthContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthContext { [redacted] }")
    }
}
#[derive(Clone, Debug)]
pub struct SignRequest {
    pub room_id: String,
    pub cursor: String,
    pub user_agent: String,
    pub authenticate_ws: bool,
    pub use_mobile: bool,
    pub country: Option<String>,
    pub auth: AuthContext,
}
#[derive(Clone)]
pub struct SignedWebSocket {
    pub fetch_result: ProtoMessageFetchResult,
    pub cookie_header: String,
    pub room_id: Option<String>,
}
impl std::fmt::Debug for SignedWebSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedWebSocket")
            .field("room_id", &self.room_id)
            .field("message_count", &self.fetch_result.messages.len())
            .finish_non_exhaustive()
    }
}
#[derive(Clone)]
pub struct SignedUrl {
    pub url: String,
    pub user_agent: Option<String>,
    pub response: Value,
}
impl std::fmt::Debug for SignedUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SignedUrl { [redacted] }")
    }
}

/// Replace Euler with a custom signer without changing the connector or HTTP transport.
#[async_trait]
pub trait SigningProvider: Send + Sync {
    async fn fetch_signed_websocket(&self, request: SignRequest) -> Result<SignedWebSocket>;
    async fn sign_url(
        &self,
        url: &str,
        method: &str,
        user_agent: &str,
        session: Option<crate::cookie::CookieSession>,
    ) -> Result<SignedUrl>;
    async fn fetch_room_id(&self, unique_id: &str) -> Result<Value>;
    async fn fetch_room_info(&self, unique_id: &str) -> Result<Value>;
    async fn fetch_room_gifts(&self, room_id: &str) -> Result<Value>;
    async fn fetch_gift_gallery(&self, unique_id: &str, auth: AuthContext) -> Result<Value>;
    async fn send_room_chat(
        &self,
        room_id: &str,
        content: &str,
        auth: AuthContext,
    ) -> Result<Value>;
}

#[derive(Clone)]
pub struct EulerProvider {
    pub base_url: String,
    pub api_key: Option<String>,
    pub authenticated_host: Option<String>,
    pub headers: StringMap,
    pub client: Client,
    pub max_response_bytes: usize,
}
impl Default for EulerProvider {
    fn default() -> Self {
        Self {
            base_url: std::env::var("SIGN_API_URL")
                .unwrap_or_else(|_| "https://api.eulerstream.com".into()),
            api_key: std::env::var("SIGN_API_KEY").ok(),
            authenticated_host: std::env::var("WHITELIST_AUTHENTICATED_SESSION_ID_HOST").ok(),
            headers: StringMap::new(),
            max_response_bytes: 16 * 1024 * 1024,
            client: Client::builder()
                .timeout(crate::config::env_duration("TIKTOK_CLIENT_TIMEOUT", 10_000))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("HTTP transport"),
        }
    }
}
impl std::fmt::Debug for EulerProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EulerProvider")
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}
impl EulerProvider {
    pub fn new(api_key: Option<String>) -> Self {
        Self {
            api_key,
            ..Default::default()
        }
    }
    pub async fn request(
        &self,
        method: Method,
        path: &str,
        query: &[(String, String)],
        body: Option<Value>,
        auth: Option<&AuthContext>,
    ) -> Result<Response> {
        let mut url = url::Url::parse(&format!(
            "{}/{}",
            self.base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        ))?;
        url.query_pairs_mut()
            .extend_pairs(query.iter().map(|(k, v)| (k, v)));
        let mut request = self.client.request(method, url).header(
            "User-Agent",
            format!("tiktok-live-connector-rust/{}", crate::VERSION),
        );
        if let Some(key) = &self.api_key {
            request = request.header("x-api-key", key);
        }
        for (key, value) in &self.headers {
            request = request.header(key, value);
        }
        if let Some(auth) = auth {
            if !auth.cookie.is_empty() {
                request = request.header("x-cookie-header", &auth.cookie);
            } else if let Some(token) = &auth.oauth_token {
                request = request.header("x-oauth-token", token);
            }
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        Ok(request.send().await?)
    }
    async fn json(&self, path: &str, auth: Option<&AuthContext>) -> Result<Value> {
        let response = self.request(Method::GET, path, &[], None, auth).await?;
        crate::http_body::json_limited(check_status(response).await?, self.max_response_bytes).await
    }
    fn anchor_path(unique_id: &str, operation: &str) -> String {
        format!("webcast/anchors/{}/{operation}", encode_segment(unique_id))
    }
}
pub fn encode_segment(value: &str) -> String {
    percent_encoding::utf8_percent_encode(value, percent_encoding::NON_ALPHANUMERIC).to_string()
}

pub async fn check_status(response: Response) -> Result<Response> {
    let status = response.status().as_u16();
    if status == 200 {
        return Ok(response);
    }
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let request_id = header("x-request-id").or_else(|| header("x-log-id"));
    let agent_id = header("x-agent-id");
    let retry_after = header("retry-after")
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    let reset_time_ms = header("x-ratelimit-reset")
        .and_then(|v| v.parse::<u64>().ok())
        .map(|v| v.saturating_mul(1000));
    let body = crate::http_body::read_limited(response, 1024 * 1024).await?;
    let text = String::from_utf8_lossy(&body);
    let message = text.chars().take(4096).collect::<String>();
    if status == 429 {
        return Err(Error::RateLimit {
            retry_after: Duration::from_secs(retry_after),
            reset_time_ms,
            message,
            request_id,
            agent_id,
        });
    }
    if [401, 402, 403].contains(&status) {
        return Err(Error::PremiumFeature(format!("HTTP {status}: {message}")));
    }
    Err(Error::SignApi {
        status,
        message,
        request_id,
        agent_id,
    })
}

#[async_trait]
impl SigningProvider for EulerProvider {
    async fn fetch_signed_websocket(&self, request: SignRequest) -> Result<SignedWebSocket> {
        if request.use_mobile && !request.authenticate_ws {
            return Err(Error::AuthenticatedWebSocket(
                "Mobile flow requires authenticate_ws=true".into(),
            ));
        }
        if request.authenticate_ws {
            let url = url::Url::parse(&self.base_url)?;
            let host = match url.port() {
                Some(port) => format!("{}:{port}", url.host_str().unwrap_or("")),
                None => url.host_str().unwrap_or("").into(),
            };
            if self.authenticated_host.as_deref() != Some(&host) {
                return Err(Error::AuthenticatedWebSocket(format!(
                    "Set WHITELIST_AUTHENTICATED_SESSION_ID_HOST to {host} to forward session cookies"
                )));
            }
            if request.auth.cookie.is_empty() {
                return Err(Error::AuthenticatedWebSocket(
                    "Cookie session is required".into(),
                ));
            }
        }
        let mut query = vec![
            ("client".into(), LIBRARY_IDENTITY.into()),
            ("cursor".into(), request.cursor),
            ("user_agent".into(), request.user_agent),
            ("client_enter".into(), "true".into()),
            (
                "platform".into(),
                if request.use_mobile { "mobile" } else { "web" }.into(),
            ),
        ];
        if let Some(country) = request.country {
            query.push(("country".into(), country));
        }
        let auth = request.authenticate_ws.then_some(&request.auth);
        let response = check_status(
            self.request(
                Method::GET,
                &format!("webcast/rooms/{}/connect", encode_segment(&request.room_id)),
                &query,
                None,
                auth,
            )
            .await?,
        )
        .await?;
        let cookie_header = response
            .headers()
            .get("x-set-tt-cookie")
            .and_then(|v| v.to_str().ok())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                Error::response(
                    "fetchSignedWebSocket",
                    "No cookies received from sign server",
                )
            })?
            .to_string();
        let room_id = response
            .headers()
            .get("x-room-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let binary = crate::http_body::read_limited(response, self.max_response_bytes).await?;
        let fetch_result = ProtoMessageFetchResult::decode(binary.as_slice()).map_err(|e| {
            Error::SchemaDecode {
                schema: "ProtoMessageFetchResult".into(),
                message: e.to_string(),
            }
        })?;
        Ok(SignedWebSocket {
            fetch_result,
            cookie_header,
            room_id,
        })
    }
    async fn sign_url(
        &self,
        url: &str,
        method: &str,
        user_agent: &str,
        session: Option<crate::cookie::CookieSession>,
    ) -> Result<SignedUrl> {
        let mut clean_url = url::Url::parse(url)?;
        let pairs: Vec<_> = clean_url
            .query_pairs()
            .filter(|(k, _)| !["X-Bogus", "X-Gnarly", "msToken"].contains(&k.as_ref()))
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        clean_url.query_pairs_mut().clear().extend_pairs(pairs);
        let mut body = json!({"url":clean_url.as_str(),"method":method,"userAgent":user_agent});
        if let Some(session) = session {
            body["sessionId"] = json!(session.session_id);
            body["ttTargetIdc"] = json!(session.tt_target_idc);
        }
        let response = check_status(
            self.request(
                Method::POST,
                "tiktok/sign_url",
                &[("client".into(), LIBRARY_IDENTITY.into())],
                Some(body),
                None,
            )
            .await?,
        )
        .await?;
        let response = crate::http_body::json_limited(response, self.max_response_bytes).await?;
        if response
            .pointer("/response/tokens")
            .and_then(Value::as_object)
            .is_none_or(|v| v.is_empty())
        {
            return Err(Error::SignatureMissingTokens);
        }
        let url = response
            .pointer("/response/signedUrl")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .ok_or(Error::SignatureMissingTokens)?
            .to_string();
        let user_agent = response
            .pointer("/response/userAgent")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok(SignedUrl {
            url,
            user_agent,
            response,
        })
    }
    async fn fetch_room_id(&self, unique_id: &str) -> Result<Value> {
        self.json(&Self::anchor_path(unique_id, "room_id"), None)
            .await
    }
    async fn fetch_room_info(&self, unique_id: &str) -> Result<Value> {
        self.json(&Self::anchor_path(unique_id, "room_info"), None)
            .await
    }
    async fn fetch_room_gifts(&self, room_id: &str) -> Result<Value> {
        self.json(
            &format!("webcast/rooms/{}/gifts", encode_segment(room_id)),
            None,
        )
        .await
    }
    async fn fetch_gift_gallery(&self, unique_id: &str, auth: AuthContext) -> Result<Value> {
        self.json(&Self::anchor_path(unique_id, "gift_gallery"), Some(&auth))
            .await
    }
    async fn send_room_chat(
        &self,
        room_id: &str,
        content: &str,
        auth: AuthContext,
    ) -> Result<Value> {
        if room_id.is_empty() {
            return Err(Error::request("sendRoomChat", "Room ID required"));
        }
        let response = check_status(
            self.request(
                Method::POST,
                &format!("webcast/rooms/{}/chat", encode_segment(room_id)),
                &[],
                Some(json!({"content":content})),
                Some(&auth),
            )
            .await?,
        )
        .await?;
        crate::http_body::json_limited(response, self.max_response_bytes).await
    }
}
