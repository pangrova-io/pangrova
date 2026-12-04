//! Common strict exact object response facts for both official SDK cohorts.
//! Transport and provider selection stay outside this wire policy.
use chrono::DateTime;
use reqwest::{header, StatusCode};

pub(crate) const MAX_RANGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_STAT_HEADER_BYTES: usize = 16 * 1024;
pub(crate) const MAX_STAT_VERSION_BYTES: usize = 1024;
pub(crate) const MAX_STAT_ETAG_BYTES: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ExactStatFailure {
    Transport,
    Deadline,
    Authorization,
    Response,
}

pub(crate) struct ExactVersionStat {
    pub version: String,
    pub size: u64,
    pub last_modified_seconds: i64,
    pub etag: Option<String>,
}

pub(crate) fn require_stat(
    status: StatusCode, headers: &header::HeaderMap,
    expected_version: &str, expected_size: u64,
) -> Result<ExactVersionStat, ExactStatFailure> {
    match status {
        StatusCode::OK => (),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => return Err(ExactStatFailure::Authorization),
        _ => return Err(ExactStatFailure::Response),
    }
    // HEAD has no response payload. Content-Length is the original full
    // object size, not a range/body allocation. Only actual headers become
    // observed metadata; do not use the issued receipt as the response.
    let accepted_header_bytes = headers.iter().fold(0usize, |bytes, (name, value)| {
        bytes.saturating_add(name.as_str().len()).saturating_add(value.as_bytes().len())
    });
    if accepted_header_bytes > MAX_STAT_HEADER_BYTES
        || headers.contains_key(header::CONTENT_RANGE)
        || headers.contains_key(header::TRANSFER_ENCODING)
        || headers.get_all(header::CONTENT_ENCODING).iter().count() > 1
        || headers.get(header::CONTENT_ENCODING)
            .is_some_and(|value| value.as_bytes() != b"identity")
    {
        return Err(ExactStatFailure::Response);
    }
    let version = stat_header(headers, "x-amz-version-id", MAX_STAT_VERSION_BYTES)?;
    let length = stat_header(headers, "content-length", 20)?;
    if !length.bytes().all(|value| value.is_ascii_digit()) {
        return Err(ExactStatFailure::Response);
    }
    let size = length.parse::<u64>().map_err(|_| ExactStatFailure::Response)?;
    if version != expected_version || size != expected_size {
        return Err(ExactStatFailure::Response);
    }
    let modified = stat_header(headers, "last-modified", 128)?;
    let last_modified_seconds = DateTime::parse_from_rfc2822(modified)
        .map_err(|_| ExactStatFailure::Response)?.timestamp();
    let etag = if headers.contains_key(header::ETAG) {
        let observed = stat_header(headers, "etag", MAX_STAT_ETAG_BYTES)?;
        if observed == "*" {
            return Err(ExactStatFailure::Response);
        }
        Some(observed.to_owned())
    } else {
        None
    };
    Ok(ExactVersionStat { version: version.to_owned(), size, last_modified_seconds, etag })
}

pub(crate) fn require_range(
    status: StatusCode, headers: &header::HeaderMap, offset: u64, last: u64,
    count: usize, object_size: u64, version: &str,
) -> Result<(), String> {
    // Do not consume error or redirect bodies even if they claim tiny
    // lengths. All successful metadata must describe this precise range.
    if status != StatusCode::PARTIAL_CONTENT {
        return Err("Scoped exact object response is not 206".into());
    }
    let content_range = format!("bytes {offset}-{last}/{}", object_size);
    if single_header(headers, "content-range") != Some(content_range.as_bytes())
        || single_header(headers, "content-length") != Some(count.to_string().as_bytes())
        || single_header(headers, "x-amz-version-id") != Some(version.as_bytes())
        || headers.contains_key(header::TRANSFER_ENCODING)
        || headers.get_all(header::CONTENT_ENCODING).iter().count() > 1
        || headers
            .get(header::CONTENT_ENCODING)
            .is_some_and(|value| value.as_bytes() != b"identity")
    {
        return Err(
            "Scoped exact object response differs from original version, size or range".into(),
        );
    }
    Ok(())
}

fn single_header<'a>(headers: &'a header::HeaderMap, name: &str) -> Option<&'a [u8]> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    Some(value.as_bytes())
}

fn stat_header<'a>(headers: &'a header::HeaderMap, name: &str, maximum: usize)
    -> Result<&'a str, ExactStatFailure> {
    let value = single_header(headers, name).ok_or(ExactStatFailure::Response)?;
    let text = std::str::from_utf8(value).map_err(|_| ExactStatFailure::Response)?;
    if text.is_empty() || text.len() > maximum || text.chars().any(char::is_control) {
        return Err(ExactStatFailure::Response);
    }
    Ok(text)
}

pub(crate) fn copy_chunk(destination: &mut [u8], read: &mut usize, chunk: &[u8])
    -> Result<(), String> {
    if chunk.len() > destination.len() - *read {
        return Err("Scoped exact object response exceeded its admitted range".into());
    }
    destination[*read..*read + chunk.len()].copy_from_slice(chunk);
    *read += chunk.len();
    Ok(())
}

pub(crate) fn finish_range(count: usize, read: usize) -> Result<(), String> {
    if read != count {
        return Err("Incomplete scoped exact object response".into());
    }
    Ok(())
}
