use crate::config::StringMap;
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};

pub const SESSION_COOKIE_NAMES: &[&str] = &["sessionid", "sessionid_ss", "sid_tt", "sid_guard"];
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CookieSession {
    pub session_id: String,
    pub tt_target_idc: String,
}
impl std::fmt::Debug for CookieSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CookieSession")
            .field("session_id", &"[redacted]")
            .field("tt_target_idc", &self.tt_target_idc)
            .finish()
    }
}
#[derive(Clone, Default)]
pub struct CookieJar {
    pub store: StringMap,
}
impl std::fmt::Debug for CookieJar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CookieJar")
            .field("names", &self.store.keys().collect::<Vec<_>>())
            .finish()
    }
}
impl CookieJar {
    pub fn new() -> Self {
        Self::from_header("tt-target-idc=useast1a")
    }
    pub fn from_header(header: &str) -> Self {
        let mut jar = Self::default();
        for item in header.split(';') {
            jar.process_set_cookie_header(item);
        }
        jar
    }
    pub fn process_set_cookie_header(&mut self, header: &str) {
        if let Some((k, v)) = header
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .split_once('=')
            && !k.is_empty()
        {
            self.store.insert(decode(k), decode(v));
        }
    }
    pub fn set_session_bundle(&mut self, session: &CookieSession) {
        for &key in SESSION_COOKIE_NAMES {
            self.store.insert(key.into(), session.session_id.clone());
        }
        self.store
            .insert("tt-target-idc".into(), session.tt_target_idc.clone());
    }
    pub fn get_session_bundle(&self) -> Option<CookieSession> {
        let session_id = SESSION_COOKIE_NAMES
            .iter()
            .filter_map(|k| self.store.get(*k))
            .find(|v| !v.is_empty())?;
        let idc = self.store.get("tt-target-idc").filter(|v| !v.is_empty())?;
        Some(CookieSession {
            session_id: session_id.clone(),
            tt_target_idc: idc.clone(),
        })
    }
    pub fn cookie_string(&self) -> String {
        self.serialize(false)
    }
    pub fn anonymous_cookie_string(&self) -> String {
        self.serialize(true)
    }
    fn serialize(&self, anonymous: bool) -> String {
        self.store
            .iter()
            .filter(|(k, _)| {
                !anonymous
                    || (!SESSION_COOKIE_NAMES.contains(&k.as_str())
                        && k.as_str() != "tt-target-idc")
            })
            .map(|(k, v)| format!("{}={}", encode(k), encode(v)))
            .collect::<Vec<_>>()
            .join("; ")
    }
}
fn decode(v: &str) -> String {
    percent_decode_str(v).decode_utf8_lossy().into_owned()
}
const COOKIE_ENCODE_SET: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');
fn encode(v: &str) -> String {
    utf8_percent_encode(v, COOKIE_ENCODE_SET).to_string()
}
