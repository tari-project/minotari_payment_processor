use std::error;
use std::fmt;

#[derive(Debug, Clone)]
pub struct ResponseContent<T> {
    pub status: reqwest::StatusCode,
    pub content: String,
    pub entity: Option<T>,
}

#[derive(Debug)]
pub enum Error<T> {
    Reqwest(reqwest::Error),
    Serde(serde_json::Error),
    Io(std::io::Error),
    ResponseError(ResponseContent<T>),
}

impl<T> fmt::Display for Error<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (module, e) = match self {
            Error::Reqwest(e) => ("reqwest", e.to_string()),
            Error::Serde(e) => ("serde", e.to_string()),
            Error::Io(e) => ("IO", e.to_string()),
            Error::ResponseError(e) => ("response", format!("status code {}", e.status)),
        };
        write!(f, "error in {}: {}", module, e)
    }
}

impl<T: fmt::Debug> error::Error for Error<T> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(match self {
            Error::Reqwest(e) => e,
            Error::Serde(e) => e,
            Error::Io(e) => e,
            Error::ResponseError(_) => return None,
        })
    }
}

impl<T> From<reqwest::Error> for Error<T> {
    fn from(e: reqwest::Error) -> Self {
        Error::Reqwest(e)
    }
}

impl<T> From<serde_json::Error> for Error<T> {
    fn from(e: serde_json::Error) -> Self {
        Error::Serde(e)
    }
}

impl<T> From<std::io::Error> for Error<T> {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// Percent-encodes a URL path segment per RFC 3986 (encoding spaces as `%20` rather than `+` and
/// escaping `.` / `..` dot-segments so path parameters cannot alter route structure).
pub fn urlencode<T: AsRef<str>>(s: T) -> String {
    let raw = s.as_ref();
    if raw == "." {
        return "%2E".to_string();
    }
    if raw == ".." {
        return "%2E%2E".to_string();
    }

    let mut encoded = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(b));
        } else {
            use fmt::Write as _;
            let _ = write!(&mut encoded, "%{b:02X}");
        }
    }
    encoded
}

pub fn parse_deep_object(prefix: &str, value: &serde_json::Value) -> Vec<(String, String)> {
    if let serde_json::Value::Object(object) = value {
        let mut params = vec![];

        for (key, value) in object {
            match value {
                serde_json::Value::Object(_) => {
                    params.append(&mut parse_deep_object(&format!("{}[{}]", prefix, key), value))
                },
                serde_json::Value::Array(array) => {
                    for (i, value) in array.iter().enumerate() {
                        params.append(&mut parse_deep_object(&format!("{}[{}][{}]", prefix, key, i), value));
                    }
                },
                serde_json::Value::String(s) => params.push((format!("{}[{}]", prefix, key), s.clone())),
                _ => params.push((format!("{}[{}]", prefix, key), value.to_string())),
            }
        }

        return params;
    }

    unimplemented!("Only objects are supported with style=deepObject")
}

/// Internal use only
/// A content type supported by this client.
#[allow(dead_code)]
enum ContentType {
    Json,
    Text,
    Unsupported(String),
}

impl From<&str> for ContentType {
    fn from(content_type: &str) -> Self {
        let media_type = content_type.split(';').next().unwrap_or("").trim().to_ascii_lowercase();
        if media_type == "application/json" || (media_type.starts_with("application/") && media_type.ends_with("+json"))
        {
            Self::Json
        } else if media_type == "text/plain" {
            Self::Text
        } else {
            Self::Unsupported(content_type.to_string())
        }
    }
}

pub mod accounts_api;

pub mod configuration;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urlencode_uses_rfc3986_path_segment_percent_encoding() {
        assert_eq!(urlencode("hot wallet"), "hot%20wallet");
        assert_eq!(urlencode("acct+1/2"), "acct%2B1%2F2");
        assert_eq!(urlencode(".."), "%2E%2E");
        assert_eq!(urlencode("."), "%2E");
        assert_eq!(urlencode("default.account_1-ok~v2"), "default.account_1-ok~v2");
    }

    #[test]
    fn content_type_parses_media_type_case_insensitively_and_ignores_param_substrings() {
        assert!(matches!(ContentType::from("application/json"), ContentType::Json));
        assert!(matches!(
            ContentType::from("Application/JSON; charset=UTF-8"),
            ContentType::Json
        ));
        assert!(matches!(
            ContentType::from("application/problem+json; charset=utf-8"),
            ContentType::Json
        ));
        assert!(matches!(
            ContentType::from("Text/Plain; charset=utf-8"),
            ContentType::Text
        ));
        assert!(matches!(
            ContentType::from("application/octet-stream; filename=\"payload.json\""),
            ContentType::Unsupported(_)
        ));
    }
}
