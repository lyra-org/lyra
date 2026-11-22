// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Reading what a request carries beyond its route: who it comes from and its body.

mod address;
mod base_url;
mod body;
pub(crate) mod origin;

pub(crate) use address::client_address;
pub(crate) use base_url::{
    ConnectionScheme,
    base_url,
};
pub(crate) use body::UnreadBody;
#[cfg(test)]
pub(crate) use body::watched_body;

use axum::http::{
    HeaderMap,
    HeaderValue,
    header::AUTHORIZATION,
};

/// The credential of a request's `Authorization: Bearer` header.
pub(crate) fn bearer_credential(headers: &HeaderMap) -> Option<&str> {
    let header = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let (scheme, credential) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    Some(credential.trim()).filter(|credential| !credential.is_empty())
}

/// Whether `value`, an `Authorization` header's, uses the bearer scheme Lyra authenticates,
/// however its credential is separated from the scheme.
pub(crate) fn is_bearer(value: &HeaderValue) -> bool {
    value
        .as_bytes()
        .trim_ascii_start()
        .split(u8::is_ascii_whitespace)
        .next()
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"bearer"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_credential_parser_rejects_non_bearer() {
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", "Basic abc".parse().expect("valid header"));
        assert!(bearer_credential(&headers).is_none());
    }

    #[test]
    fn bearer_credential_parser_extracts_credential() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "Authorization",
            "Bearer abc123".parse().expect("valid header"),
        );
        assert_eq!(bearer_credential(&headers), Some("abc123"));
    }

    #[test]
    fn any_whitespace_after_the_scheme_marks_a_bearer_credential() {
        for value in [
            "Bearer abc",
            "bearer\tabc",
            "BEARER  abc",
            " Bearer abc",
            "Bearer",
        ] {
            assert!(is_bearer(&HeaderValue::from_static(value)), "{value:?}");
        }
        for value in ["Bearerabc", "MediaBrowser Token=\"abc\"", "Basic abc", ""] {
            assert!(!is_bearer(&HeaderValue::from_static(value)), "{value:?}");
        }
    }

    #[test]
    fn extract_bearer_credential_requires_bearer() {
        let headers = HeaderMap::new();
        assert!(bearer_credential(&headers).is_none());
    }
}
