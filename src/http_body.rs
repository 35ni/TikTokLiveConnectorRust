use crate::{Error, Result};
pub(crate) async fn read_limited(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    if limit == 0 {
        return Err(Error::Configuration(
            "HTTP response limit must be positive".into(),
        ));
    }
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err(Error::ResponseTooLarge { limit });
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(Error::ResponseTooLarge { limit });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
pub(crate) async fn json_limited(
    response: reqwest::Response,
    limit: usize,
) -> Result<serde_json::Value> {
    Ok(serde_json::from_slice(
        &read_limited(response, limit).await?,
    )?)
}
