use axum::http::HeaderValue;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Clone, Debug, Default)]
pub struct BearerAuth {
    expected_hash: Option<[u8; 32]>,
}

impl BearerAuth {
    pub fn new(token: Option<&str>) -> Self {
        Self {
            expected_hash: token.map(|token| Sha256::digest(token.as_bytes()).into()),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.expected_hash.is_some()
    }

    pub fn verify(&self, header: Option<&HeaderValue>) -> bool {
        let Some(expected) = &self.expected_hash else {
            return true;
        };
        let Some(provided) = header.and_then(|value| value.to_str().ok()) else {
            return false;
        };
        let Some((scheme, token)) = provided.split_once(' ') else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("bearer") {
            return false;
        }
        let provided: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        provided.ct_eq(expected).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(value: &str) -> HeaderValue {
        HeaderValue::from_str(value).unwrap()
    }

    #[test]
    fn rejects_missing_short_long_and_wrong_tokens() {
        let auth = BearerAuth::new(Some("s3cret-token"));
        assert!(auth.is_enabled());
        assert!(!auth.verify(None));
        assert!(!auth.verify(Some(&header("Bearer s3cret"))));
        assert!(!auth.verify(Some(&header("Bearer s3cret-token-and-more"))));
        assert!(!auth.verify(Some(&header("Bearer S3CRET-TOKEN"))));
        assert!(!auth.verify(Some(&header("Basic s3cret-token"))));
        assert!(!auth.verify(Some(&header("s3cret-token"))));
        assert!(!auth.verify(Some(&header("Bearer "))));
    }

    #[test]
    fn accepts_exact_bearer_token() {
        let auth = BearerAuth::new(Some("s3cret-token"));
        assert!(auth.verify(Some(&header("Bearer s3cret-token"))));
        assert!(auth.verify(Some(&header("bearer s3cret-token"))));
    }

    #[test]
    fn disabled_auth_allows_everything() {
        let auth = BearerAuth::new(None);
        assert!(!auth.is_enabled());
        assert!(auth.verify(None));
    }
}
