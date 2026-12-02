use std::error::Error as StdError;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use agent_core::AgentError;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use url::{Host, Url};

use crate::config::SsrfPolicy;

pub fn is_blocked_host(host: &str) -> bool {
    let normalized = host.trim_end_matches('.').to_ascii_lowercase();
    normalized == "localhost" || normalized.ends_with(".localhost")
}

fn ipv4_in(addr: Ipv4Addr, network: Ipv4Addr, prefix: u32) -> bool {
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    u32::from(addr) & mask == u32::from(network) & mask
}

fn ipv6_in(addr: Ipv6Addr, network: Ipv6Addr, prefix: u32) -> bool {
    let mask = if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    };
    u128::from(addr) & mask == u128::from(network) & mask
}

pub fn is_blocked_ip(addr: IpAddr) -> bool {
    match addr {
        IpAddr::V4(addr) => [
            (Ipv4Addr::new(0, 0, 0, 0), 8),
            (Ipv4Addr::new(10, 0, 0, 0), 8),
            (Ipv4Addr::new(100, 64, 0, 0), 10),
            (Ipv4Addr::new(127, 0, 0, 0), 8),
            (Ipv4Addr::new(169, 254, 0, 0), 16),
            (Ipv4Addr::new(172, 16, 0, 0), 12),
            (Ipv4Addr::new(192, 0, 0, 0), 24),
            (Ipv4Addr::new(192, 0, 2, 0), 24),
            (Ipv4Addr::new(192, 168, 0, 0), 16),
            (Ipv4Addr::new(198, 18, 0, 0), 15),
            (Ipv4Addr::new(198, 51, 100, 0), 24),
            (Ipv4Addr::new(203, 0, 113, 0), 24),
            (Ipv4Addr::new(224, 0, 0, 0), 4),
            (Ipv4Addr::new(240, 0, 0, 0), 4),
        ]
        .iter()
        .any(|(network, prefix)| ipv4_in(addr, *network, *prefix)),
        IpAddr::V6(addr) => {
            if let Some(mapped) = addr.to_ipv4_mapped() {
                return is_blocked_ip(IpAddr::V4(mapped));
            }
            let raw = u128::from(addr);
            if raw >> 32 == 0 {
                return true;
            }
            [
                (Ipv6Addr::UNSPECIFIED, 128),
                (Ipv6Addr::LOCALHOST, 128),
                ("fc00::".parse().expect("valid IPv6 network"), 7),
                ("fe80::".parse().expect("valid IPv6 network"), 10),
                ("ff00::".parse().expect("valid IPv6 network"), 8),
                ("64:ff9b::".parse().expect("valid IPv6 network"), 96),
                ("64:ff9b:1::".parse().expect("valid IPv6 network"), 48),
                ("2002::".parse().expect("valid IPv6 network"), 16),
                ("2001:db8::".parse().expect("valid IPv6 network"), 32),
            ]
            .iter()
            .any(|(network, prefix)| ipv6_in(addr, *network, *prefix))
        }
    }
}

pub fn validate_url(raw: &str, policy: &SsrfPolicy) -> Result<Url, AgentError> {
    let url = Url::parse(raw)
        .map_err(|error| AgentError::InvalidRequest(format!("invalid URL: {error}")))?;
    match url.scheme() {
        "https" => {}
        "http" if policy.allow_http => {}
        "http" => {
            return Err(AgentError::InvalidRequest(
                "HTTP URL is disallowed by SSRF policy".to_owned(),
            ));
        }
        scheme => {
            return Err(AgentError::InvalidRequest(format!(
                "unsupported URL scheme '{scheme}'"
            )));
        }
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(AgentError::InvalidRequest(
            "embedded URL credentials are forbidden".to_owned(),
        ));
    }
    let host = url
        .host()
        .ok_or_else(|| AgentError::InvalidRequest("URL must include a host".to_owned()))?;
    if policy.block_private_ips {
        let blocked = match host {
            Host::Domain(name) => is_blocked_host(name),
            Host::Ipv4(addr) => is_blocked_ip(IpAddr::V4(addr)),
            Host::Ipv6(addr) => is_blocked_ip(IpAddr::V6(addr)),
        };
        if blocked {
            return Err(AgentError::InvalidRequest(
                "URL host is blocked by SSRF policy".to_owned(),
            ));
        }
    }
    Ok(url)
}

#[derive(Debug)]
pub struct SsrfBlocked(pub &'static str);

impl fmt::Display for SsrfBlocked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "blocked by SSRF policy: {}", self.0)
    }
}

impl StdError for SsrfBlocked {}

pub(crate) fn find_ssrf_block<'a>(error: &'a (dyn StdError + 'static)) -> Option<&'a SsrfBlocked> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(blocked) = error.downcast_ref::<SsrfBlocked>() {
            return Some(blocked);
        }
        if let Some(io_error) = error.downcast_ref::<io::Error>() {
            if let Some(blocked) = io_error
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<SsrfBlocked>())
            {
                return Some(blocked);
            }
        }
        current = error.source();
    }
    None
}

pub(crate) fn validate_redirect(url: &Url, policy: &SsrfPolicy) -> Result<(), SsrfBlocked> {
    validate_url(url.as_str(), policy)
        .map(|_| ())
        .map_err(|_| SsrfBlocked("redirect target"))
}

#[derive(Clone)]
pub struct SsrfDnsResolver {
    inner: Option<Arc<dyn Resolve>>,
}

impl SsrfDnsResolver {
    pub fn new() -> Self {
        Self { inner: None }
    }

    pub fn with_inner(inner: Arc<dyn Resolve>) -> Self {
        Self { inner: Some(inner) }
    }
}

impl Default for SsrfDnsResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl Resolve for SsrfDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let inner = self.inner.clone();
        Box::pin(async move {
            if is_blocked_host(&host) {
                return Err(Box::new(SsrfBlocked("localhost hostname")) as _);
            }
            let resolved: Vec<SocketAddr> = match inner {
                Some(inner) => {
                    let parsed = host.parse().map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "invalid DNS hostname")
                    })?;
                    inner.resolve(parsed).await?.collect()
                }
                None => tokio::net::lookup_host((host.as_str(), 0)).await?.collect(),
            };
            let allowed: Vec<_> = resolved
                .into_iter()
                .filter(|addr| !is_blocked_ip(addr.ip()))
                .collect();
            if allowed.is_empty() {
                return Err(Box::new(SsrfBlocked("all resolved addresses are private")) as _);
            }
            Ok(Box::new(allowed.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strict_redirects() -> SsrfPolicy {
        SsrfPolicy {
            allow_redirects: true,
            ..SsrfPolicy::strict()
        }
    }

    #[test]
    fn redirect_validation_blocks_private_literals_and_https_downgrade() {
        let policy = strict_redirects();
        for target in [
            "https://169.254.169.254/latest/meta-data",
            "https://127.0.0.1/",
            "https://localhost/",
            "http://example.com/",
            "https://user:pw@example.com/",
        ] {
            let url = Url::parse(target).unwrap();
            assert!(validate_redirect(&url, &policy).is_err(), "{target}");
        }
        let ok = Url::parse("https://example.com/next").unwrap();
        assert!(validate_redirect(&ok, &policy).is_ok());
    }

    #[test]
    fn ssrf_block_is_found_through_io_and_source_chains() {
        let wrapped = io::Error::other(SsrfBlocked("x"));
        assert!(find_ssrf_block(&wrapped).is_some());
        let plain = io::Error::other("boom");
        assert!(find_ssrf_block(&plain).is_none());
    }
}
