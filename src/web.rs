use crate::{
    Error, Result,
    config::{FallbackConfig, StringMap, WebConfig},
    cookie::CookieJar,
    provider::{AuthContext, SigningProvider},
};
use reqwest::{Client, Method, Response};
use serde_json::Value;
use std::sync::{Arc, RwLock};

#[derive(Clone)]
pub struct HttpRequest {
    pub base_url: String,
    pub path: String,
    pub params: StringMap,
    pub headers: StringMap,
    pub method: Method,
    pub body: Option<Value>,
    pub sign_request: bool,
}
impl std::fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpRequest")
            .field("method", &self.method)
            .field("signed", &self.sign_request)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}
impl HttpRequest {
    pub fn get(base_url: &str, path: &str) -> Self {
        Self {
            base_url: base_url.into(),
            path: path.into(),
            params: StringMap::new(),
            headers: StringMap::new(),
            method: Method::GET,
            body: None,
            sign_request: false,
        }
    }
}
/// Per-client route overrides, replacing the TypeScript mutable global RouteConfig.
#[async_trait::async_trait]
pub trait RouteHandler: Send + Sync {
    async fn call(&self, client: &WebcastHttpClient, arguments: Value) -> Result<Value>;
}
pub type RouteConfig = std::collections::HashMap<String, Arc<dyn RouteHandler>>;

#[derive(Clone)]
pub struct WebcastHttpClient {
    pub config: WebConfig,
    pub client_params: StringMap,
    pub client_headers: StringMap,
    pub cookie_jar: Arc<RwLock<CookieJar>>,
    pub oauth_token: Option<String>,
    pub provider: Arc<dyn SigningProvider>,
    pub client: Client,
    pub room_id_config: FallbackConfig,
    pub is_live_config: FallbackConfig,
    pub routes: RouteConfig,
    connection_state: Option<Arc<RwLock<crate::ConnectionState>>>,
}
impl WebcastHttpClient {
    pub fn new(config: WebConfig, provider: Arc<dyn SigningProvider>) -> Result<Self> {
        if config.timeout.is_zero() || config.max_response_bytes == 0 {
            return Err(Error::Configuration(
                "HTTP timeout and response limit must be positive".into(),
            ));
        }
        let client = Client::builder()
            .timeout(config.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut headers = config.headers.clone();
        let cookie_key = headers
            .keys()
            .find(|k| k.eq_ignore_ascii_case("cookie"))
            .cloned();
        let cookie = cookie_key.and_then(|k| headers.remove(&k));
        Ok(Self {
            client_params: config.params.clone(),
            client_headers: headers,
            config,
            provider,
            client,
            cookie_jar: Arc::new(RwLock::new(
                cookie.map_or_else(CookieJar::new, |s| CookieJar::from_header(&s)),
            )),
            oauth_token: None,
            room_id_config: Default::default(),
            is_live_config: Default::default(),
            routes: Default::default(),
            connection_state: None,
        })
    }
    pub(crate) fn attach_state(&mut self, state: Arc<RwLock<crate::ConnectionState>>) {
        self.connection_state = Some(state);
    }
    pub fn room_id(&self) -> String {
        if let Some(state) = &self.connection_state {
            return state.read().unwrap().room_id.clone();
        }
        self.client_params
            .get("room_id")
            .cloned()
            .unwrap_or_default()
    }
    pub fn set_room_id(&mut self, room_id: &str) {
        self.client_params.insert("room_id".into(), room_id.into());
        if let Some(state) = &self.connection_state {
            state.write().unwrap().room_id = room_id.into();
        }
    }
    pub fn auth_context(&self) -> AuthContext {
        AuthContext {
            cookie: self.cookie_jar.read().unwrap().cookie_string(),
            oauth_token: self.oauth_token.clone(),
        }
    }
    pub async fn request(&self, request: HttpRequest) -> Result<Response> {
        let mut url = url::Url::parse(&format!(
            "{}/{}",
            request.base_url.trim_end_matches('/'),
            request.path.trim_start_matches('/')
        ))?;
        let mut params = self.client_params.clone();
        if let Some(state) = &self.connection_state {
            let state = state.read().unwrap();
            params.insert("room_id".into(), state.room_id.clone());
            if state.connect_state == crate::client::ConnectState::Disconnected {
                params.insert("cursor".into(), String::new());
                params.insert("internal_ext".into(), String::new());
            }
        }
        params.extend(request.params);
        url.query_pairs_mut().extend_pairs(params);
        let mut headers = self.client_headers.clone();
        for (key, value) in request.headers {
            headers.retain(|k, _| !k.eq_ignore_ascii_case(&key));
            headers.insert(key, value);
        }
        if request.sign_request {
            let session = self.cookie_jar.read().unwrap().get_session_bundle();
            let ua = headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("user-agent"))
                .map(|(_, v)| v.as_str())
                .unwrap_or("");
            let signed = self
                .provider
                .sign_url(url.as_str(), request.method.as_str(), ua, session)
                .await?;
            url = url::Url::parse(&signed.url)?;
            if let Some(ua) = signed.user_agent {
                headers.retain(|k, _| !k.eq_ignore_ascii_case("user-agent"));
                headers.insert("User-Agent".into(), ua);
            }
        }
        let mut builder = self.client.request(request.method, url);
        for (key, value) in headers {
            builder = builder.header(key, value);
        }
        let cookies = self.cookie_jar.read().unwrap().cookie_string();
        if !cookies.is_empty() {
            builder = builder.header("Cookie", cookies);
        }
        if let Some(body) = request.body {
            builder = builder.json(&body);
        }
        let response = builder.send().await?;
        for cookie in response.headers().get_all("set-cookie") {
            if let Ok(cookie) = cookie.to_str() {
                self.cookie_jar
                    .write()
                    .unwrap()
                    .process_set_cookie_header(cookie);
            }
        }
        Ok(response.error_for_status()?)
    }
    pub async fn get_html_from_tiktok_website(&self, path: &str) -> Result<String> {
        let response = self
            .request(HttpRequest::get(&self.config.web_base, path))
            .await?;
        Ok(String::from_utf8_lossy(
            &crate::http_body::read_limited(response, self.config.max_response_bytes).await?,
        )
        .into_owned())
    }
    pub async fn get_json_object_from_tiktok_api(
        &self,
        path: &str,
        params: StringMap,
        sign: bool,
    ) -> Result<Value> {
        let mut r = HttpRequest::get(&self.config.web_base, path);
        r.params = params;
        r.sign_request = sign;
        crate::http_body::json_limited(self.request(r).await?, self.config.max_response_bytes).await
    }
    pub async fn get_json_object_from_webcast_api(
        &self,
        path: &str,
        params: StringMap,
        sign: bool,
    ) -> Result<Value> {
        let mut r = HttpRequest::get(&self.config.webcast_base, &format!("webcast/{path}"));
        r.params = params;
        r.sign_request = sign;
        crate::http_body::json_limited(self.request(r).await?, self.config.max_response_bytes).await
    }
    pub async fn post_json_object_to_webcast_api(
        &self,
        path: &str,
        params: StringMap,
        body: Value,
        sign: bool,
    ) -> Result<Value> {
        let mut r = HttpRequest::get(&self.config.webcast_base, &format!("webcast/{path}"));
        r.params = params;
        r.sign_request = sign;
        r.method = Method::POST;
        r.body = Some(body);
        crate::http_body::json_limited(self.request(r).await?, self.config.max_response_bytes).await
    }
    pub async fn get_deserialized_object_from_webcast_api(
        &self,
        path: &str,
        params: StringMap,
        schema: &str,
        sign: bool,
    ) -> Result<Value> {
        let mut r = HttpRequest::get(&self.config.webcast_base, &format!("webcast/{path}"));
        r.params = params;
        r.sign_request = sign;
        crate::protocol::deserialize_message(
            schema,
            &crate::http_body::read_limited(self.request(r).await?, self.config.max_response_bytes)
                .await?,
        )
    }
    pub async fn fetch_room_info_from_html(&self, unique_id: &str) -> Result<Value> {
        if let Some(handler) = self.routes.get("fetchRoomInfoFromHtml") {
            return handler
                .call(self, serde_json::json!({"uniqueId":unique_id}))
                .await;
        }
        let html = self
            .get_html_from_tiktok_website(&format!("@{unique_id}/live"))
            .await?;
        extract_room_info_from_html(&html, &self.config.html_extraction_pattern)
    }
    pub async fn fetch_room_info_from_api_live(&self, unique_id: &str) -> Result<Value> {
        if let Some(handler) = self.routes.get("fetchRoomInfoFromApiLive") {
            return handler
                .call(self, serde_json::json!({"uniqueId":unique_id}))
                .await;
        }
        let data = self
            .get_json_object_from_tiktok_api(
                "api-live/user/room/",
                [
                    ("uniqueId".into(), unique_id.into()),
                    ("sourceType".into(), "54".into()),
                ]
                .into(),
                false,
            )
            .await?;
        if data["statusCode"].as_i64().is_some_and(|v| v != 0)
            || !valid_string(&data["data"]["user"]["roomId"])
        {
            return Err(Error::response(
                "fetchRoomInfoFromApiLive",
                "API error or missing roomId",
            ));
        }
        Ok(data)
    }
    pub async fn fetch_room_info(&self, room_id: Option<&str>) -> Result<Value> {
        let room_id = self.require_room_id(room_id, "fetchRoomInfo")?;
        if let Some(handler) = self.routes.get("fetchRoomInfo") {
            return handler
                .call(self, serde_json::json!({"roomId":room_id}))
                .await;
        }
        self.get_json_object_from_webcast_api(
            "room/info/",
            [("room_id".into(), room_id)].into(),
            false,
        )
        .await
    }
    pub async fn fetch_room_gifts(&self, room_id: Option<&str>) -> Result<Value> {
        let room_id = self.require_room_id(room_id, "fetchRoomGifts")?;
        if let Some(handler) = self.routes.get("fetchRoomGifts") {
            return handler
                .call(self, serde_json::json!({"roomId":room_id}))
                .await;
        }
        let data = self
            .get_json_object_from_webcast_api(
                "gift/list/",
                [("room_id".into(), room_id)].into(),
                true,
            )
            .await?;
        data.pointer("/data/gifts")
            .filter(|v| v.is_array())
            .cloned()
            .ok_or_else(|| Error::response("fetchRoomGifts", "Missing gift list"))
    }
    fn require_room_id(&self, room_id: Option<&str>, route: &str) -> Result<String> {
        let id = room_id
            .map(str::to_string)
            .unwrap_or_else(|| self.room_id());
        if id.is_empty() {
            return Err(Error::request(route, "Missing roomId"));
        }
        Ok(id)
    }
    pub async fn fetch_room_id(&self, unique_id: &str) -> Result<String> {
        if let Some(handler) = self.routes.get("fetchRoomIdComposite") {
            return handler
                .call(self, serde_json::json!({"uniqueId":unique_id}))
                .await?
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| Error::response("fetchRoomId", "Expected string"));
        }
        let mut causes = vec![];
        if !self.room_id_config.skip_html {
            match self
                .fetch_room_info_from_html(unique_id)
                .await
                .and_then(|v| {
                    v["user"]["roomId"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .ok_or_else(|| Error::response("html", "Missing roomId"))
                }) {
                Ok(id) => return Ok(id),
                Err(e) => causes.push(e),
            }
        }
        if !self.room_id_config.skip_api {
            match self
                .fetch_room_info_from_api_live(unique_id)
                .await
                .and_then(|v| {
                    v["data"]["user"]["roomId"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .ok_or_else(|| Error::response("api", "Missing roomId"))
                }) {
                Ok(id) => return Ok(id),
                Err(e) => causes.push(e),
            }
        }
        if !self.room_id_config.skip_provider {
            match self.provider.fetch_room_id(unique_id).await.and_then(|v| {
                if v["ok"].as_bool() != Some(true) {
                    return Err(Error::response(
                        "provider",
                        format!("Room lookup failed: {v}"),
                    ));
                }
                v["room_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| Error::response("provider", "Missing room_id"))
            }) {
                Ok(id) => return Ok(id),
                Err(e) => causes.push(e),
            }
        }
        Err(Error::Composite {
            route: "fetchRoomId".into(),
            causes,
        })
    }
    pub async fn fetch_is_live(&self, unique_id: &str) -> Result<bool> {
        if let Some(handler) = self.routes.get("fetchIsLiveComposite") {
            return handler
                .call(self, serde_json::json!({"uniqueId":unique_id}))
                .await?
                .as_bool()
                .ok_or_else(|| Error::response("fetchIsLive", "Expected boolean"));
        }
        let mut causes = vec![];
        for (skip, html) in [
            (self.is_live_config.skip_html, true),
            (self.is_live_config.skip_api, false),
        ] {
            if skip {
                continue;
            }
            let result = if html {
                self.fetch_room_info_from_html(unique_id).await
            } else {
                self.fetch_room_info_from_api_live(unique_id).await
            };
            match result.and_then(|v| {
                v.pointer(if html {
                    "/liveRoom/status"
                } else {
                    "/data/liveRoom/status"
                })
                .and_then(Value::as_i64)
                .map(|s| s != 4)
                .ok_or_else(|| Error::response("fetchIsLive", "Missing status"))
            }) {
                Ok(live) => return Ok(live),
                Err(e) => causes.push(e),
            }
        }
        if !self.is_live_config.skip_provider {
            match self.provider.fetch_room_id(unique_id).await.and_then(|v| {
                if v["code"].as_u64() != Some(200) {
                    return Err(Error::response(
                        "provider",
                        format!("Live lookup failed: {v}"),
                    ));
                }
                v["is_live"]
                    .as_bool()
                    .ok_or_else(|| Error::response("provider", "Missing is_live"))
            }) {
                Ok(live) => return Ok(live),
                Err(e) => causes.push(e),
            }
        }
        Err(Error::Composite {
            route: "fetchIsLive".into(),
            causes,
        })
    }
}
fn valid_string(v: &Value) -> bool {
    v.as_str().is_some_and(|s| !s.is_empty())
}
pub fn extract_room_info_from_html(html: &str, pattern: &str) -> Result<Value> {
    let regex = regex::Regex::new(pattern).map_err(|e| Error::Configuration(e.to_string()))?;
    let captures = regex.captures(html).ok_or_else(|| {
        Error::response(
            "fetchRoomInfoHtml",
            "SIGI_STATE not found; TikTok may have blocked the request",
        )
    })?;
    let data: Value = serde_json::from_str(
        captures
            .get(1)
            .ok_or_else(|| {
                Error::response("fetchRoomInfoHtml", "Pattern requires a capture group")
            })?
            .as_str(),
    )
    .map_err(|_| Error::response("fetchRoomInfoHtml", "Invalid SIGI_STATE JSON"))?;
    data.pointer("/LiveRoom/liveRoomUserInfo")
        .filter(|v| !v.is_null())
        .cloned()
        .ok_or_else(|| Error::response("fetchRoomInfoHtml", "Missing LiveRoom object"))
}
