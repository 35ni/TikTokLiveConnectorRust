use rand::seq::IndexedRandom;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};

pub type StringMap = BTreeMap<String, String>;
pub fn env_duration(name: &str, default_ms: u64) -> Duration {
    Duration::from_millis(
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default_ms),
    )
}
fn randomize(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| v.eq_ignore_ascii_case("true"))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DevicePreset {
    pub user_agent: String,
    pub browser_name: String,
    pub browser_version: String,
    pub browser_platform: String,
    pub os: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScreenPreset {
    pub screen_width: u32,
    pub screen_height: u32,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LocationPreset {
    pub lang_country: String,
    pub lang: String,
    pub country: String,
    pub tz_name: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClientPresets {
    pub device: DevicePreset,
    pub screen: ScreenPreset,
    pub location: LocationPreset,
}

pub fn user_agent_to_device_preset(user_agent: &str) -> DevicePreset {
    let (name, version) = user_agent.split_once('/').unwrap_or((user_agent, ""));
    let mac = user_agent.contains("Macintosh");
    DevicePreset {
        user_agent: user_agent.into(),
        browser_name: name.into(),
        browser_version: version.into(),
        browser_platform: if mac { "MacIntel" } else { "Win32" }.into(),
        os: if mac { "mac" } else { "windows" }.into(),
    }
}
pub fn generate_device_id() -> String {
    (0..19)
        .map(|_| char::from(b'0' + rand::random_range(0..10)))
        .collect()
}
impl Default for ClientPresets {
    fn default() -> Self {
        let data: Value = serde_json::from_str(include_str!("presets.json")).unwrap();
        let agents = data["UserAgents"].as_array().unwrap();
        let device = if randomize("RANDOMIZE_TIKTOK_DEVICE") {
            agents.choose(&mut rand::rng()).unwrap()
        } else {
            &agents[6]
        };
        let screens = data["Screens"].as_array().unwrap();
        let locations = data["Locations"].as_array().unwrap();
        Self {
            device: user_agent_to_device_preset(device.as_str().unwrap()),
            screen: if randomize("RANDOMIZE_TIKTOK_SCREEN") {
                serde_json::from_value(screens.choose(&mut rand::rng()).unwrap().clone()).unwrap()
            } else {
                ScreenPreset {
                    screen_width: 1920,
                    screen_height: 1080,
                }
            },
            location: if randomize("RANDOMIZE_TIKTOK_LOCATION") {
                serde_json::from_value(locations.choose(&mut rand::rng()).unwrap().clone()).unwrap()
            } else {
                LocationPreset {
                    lang_country: "en-DE".into(),
                    lang: "en".into(),
                    country: "DE".into(),
                    tz_name: "Europe/Berlin".into(),
                }
            },
        }
    }
}
fn map(entries: &[(&str, &str)]) -> StringMap {
    entries
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

#[derive(Clone)]
pub struct WebConfig {
    pub web_base: String,
    pub webcast_base: String,
    pub headers: StringMap,
    pub params: StringMap,
    pub timeout: Duration,
    pub max_response_bytes: usize,
    pub html_extraction_pattern: String,
}
impl std::fmt::Debug for WebConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebConfig")
            .field("timeout", &self.timeout)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}
impl WebConfig {
    pub fn from_presets(p: &ClientPresets) -> Self {
        let mut params = map(&[
            ("aid", "1988"),
            ("app_name", "tiktok_web"),
            ("browser_online", "true"),
            ("cookie_enabled", "true"),
            ("device_platform", "web_pc"),
            ("focus_state", "true"),
            ("from_page", "user"),
            ("history_len", "10"),
            ("is_fullscreen", "false"),
            ("is_page_visible", "true"),
            ("referer", "https://www.tiktok.com/"),
            ("root_referer", "https://www.tiktok.com/"),
            ("channel", "tiktok_web"),
            ("data_collection_enabled", "true"),
            ("user_is_login", "true"),
        ]);
        for (k, v) in [
            ("app_language", &p.location.lang),
            ("browser_language", &p.location.lang_country),
            ("browser_name", &p.device.browser_name),
            ("browser_platform", &p.device.browser_platform),
            ("browser_version", &p.device.browser_version),
            ("tz_name", &p.location.tz_name),
            ("os", &p.device.os),
            ("priority_region", &p.location.country),
            ("region", &p.location.country),
            ("webcast_language", &p.location.lang),
        ] {
            params.insert(k.into(), v.clone());
        }
        params.insert("screen_height".into(), p.screen.screen_height.to_string());
        params.insert("screen_width".into(), p.screen.screen_width.to_string());
        params.insert("device_id".into(), generate_device_id());
        let mut headers = map(&[
            ("Connection", "keep-alive"),
            ("Cache-Control", "max-age=0"),
            ("Accept", "text/html,application/json,application/protobuf"),
            ("Referer", "https://www.tiktok.com/"),
            ("Origin", "https://www.tiktok.com"),
            ("Accept-Language", "en-US,en;q=0.9"),
            ("Sec-Fetch-Site", "same-site"),
            ("Sec-Fetch-Mode", "cors"),
            ("Sec-Fetch-Dest", "empty"),
            ("Sec-Fetch-Ua-Mobile", "?0"),
        ]);
        headers.insert("User-Agent".into(), p.device.user_agent.clone());
        Self {
            web_base: "https://www.tiktok.com".into(),
            webcast_base: "https://webcast.tiktok.com".into(),
            headers,
            params,
            timeout: env_duration("TIKTOK_CLIENT_TIMEOUT", 10_000),
            max_response_bytes: 16 * 1024 * 1024,
            html_extraction_pattern:
                r#"(?s)<script\s+[^>]*id=["']SIGI_STATE["'][^>]*>(.*?)</script>"#.into(),
        }
    }
}
impl Default for WebConfig {
    fn default() -> Self {
        Self::from_presets(&ClientPresets::default())
    }
}

#[derive(Clone)]
pub struct WsConfig {
    pub params: StringMap,
    pub headers: StringMap,
    pub append_parameter: String,
    pub ping_interval: Duration,
    pub connect_timeout: Duration,
    pub disconnect_timeout: Duration,
    pub max_message_size: usize,
}
impl std::fmt::Debug for WsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsConfig")
            .field("connect_timeout", &self.connect_timeout)
            .field("ping_interval", &self.ping_interval)
            .field("max_message_size", &self.max_message_size)
            .field("header_names", &self.headers.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}
impl WsConfig {
    pub fn from_presets(p: &ClientPresets) -> Self {
        let web = WebConfig::from_presets(p);
        let mut params = web
            .params
            .into_iter()
            .filter(|(k, _)| {
                [
                    "app_language",
                    "browser_platform",
                    "browser_language",
                    "browser_name",
                    "browser_version",
                    "tz_name",
                    "webcast_language",
                    "screen_height",
                    "screen_width",
                ]
                .contains(&k.as_str())
            })
            .collect::<StringMap>();
        params.extend(map(&[
            ("version_code", "180800"),
            ("aid", "1988"),
            ("app_name", "tiktok_web"),
            ("browser_online", "true"),
            ("cookie_enabled", "true"),
            ("device_platform", "web"),
            ("identity", "audience"),
            ("live_id", "12"),
            ("ws_direct", "0"),
            ("sup_ws_ds_opt", "1"),
            ("update_version_code", "2.0.0"),
            ("did_rule", "3"),
            ("heartbeat_duration", "0"),
            ("resp_content_type", "protobuf"),
            ("history_comment_count", "6"),
            ("client_enter", "1"),
        ]));
        params.insert(
            "last_rtt".into(),
            rand::random_range(100.0..200.0).to_string(),
        );
        params.insert("User-Agent".into(), p.device.user_agent.clone());
        Self {
            params,
            headers: map(&[("User-Agent", &p.device.user_agent)]),
            append_parameter: "version_code=270000".into(),
            ping_interval: Duration::from_secs(10),
            connect_timeout: env_duration("WS_CONNECT_TIMEOUT_MS", 20_000),
            disconnect_timeout: env_duration("WS_DISCONNECT_TIMEOUT_MS", 2_000),
            max_message_size: 32 * 1024 * 1024,
        }
    }
}
impl Default for WsConfig {
    fn default() -> Self {
        Self::from_presets(&ClientPresets::default())
    }
}

#[derive(Clone, Debug, Default)]
pub struct FallbackConfig {
    pub skip_html: bool,
    pub skip_api: bool,
    pub skip_provider: bool,
}
