use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use agent_adapter_a2a::{
    is_blocked_host, is_blocked_ip, validate_url, A2aAdapter, A2aAdapterConfig, SsrfDnsResolver,
    SsrfPolicy, MAX_POLL_COUNT, MIN_POLL_INTERVAL,
};
use agent_core::{AgentAdapter, AgentError, AgentRequest, ExecutionContext, ExecutionId};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

fn cfg(base_url: &str) -> A2aAdapterConfig {
    A2aAdapterConfig::new("a2a-test", "a2a-test-agent", base_url)
}

fn strict_cfg(base_url: &str) -> A2aAdapterConfig {
    let mut c = cfg(base_url);
    c.ssrf_policy = SsrfPolicy::strict();
    c
}

fn assert_invalid(config: A2aAdapterConfig) {
    match A2aAdapter::try_new(config.clone()) {
        Err(AgentError::InvalidRequest(_)) => {}
        Err(other) => panic!("expected InvalidRequest for {config:?}, got {other:?}"),
        Ok(_) => panic!("expected InvalidRequest for {config:?}, got Ok"),
    }
}

#[test]
fn config_defaults_match_spec() {
    let c = cfg("http://127.0.0.1:8080");
    assert_eq!(c.agent_card_path, "/.well-known/agent.json");
    assert_eq!(c.rpc_path, "/");
    assert_eq!(c.connect_timeout, Duration::from_secs(10));
    assert_eq!(c.request_timeout, Some(Duration::from_secs(120)));
    assert_eq!(c.poll_interval, Duration::from_millis(250));
    assert_eq!(c.max_polls, 0);
    assert!(c.headers.is_empty());
    assert!(!c.streaming);
    assert_eq!(c.ssrf_policy, SsrfPolicy::default());
}

#[test]
fn ssrf_policy_default_is_local_dev_and_strict_is_production() {
    assert_eq!(
        SsrfPolicy::default(),
        SsrfPolicy {
            allow_http: true,
            block_private_ips: false,
            allow_redirects: false,
            allow_cross_origin_card_url: false,
        }
    );
    assert_eq!(
        SsrfPolicy::strict(),
        SsrfPolicy {
            allow_http: false,
            block_private_ips: true,
            allow_redirects: false,
            allow_cross_origin_card_url: false,
        }
    );
}

#[test]
fn config_and_adapter_debug_redact_header_values() {
    let mut c = cfg("http://127.0.0.1:8080");
    c.headers
        .insert("Authorization".into(), "Bearer super-secret-token".into());
    c.headers
        .insert("X-Api-Key".into(), "my-private-key".into());

    let debug = format!("{c:?}");
    assert!(debug.contains("Authorization"), "{debug}");
    assert!(debug.contains("X-Api-Key"), "{debug}");
    assert!(debug.contains("[REDACTED]"), "{debug}");
    assert!(!debug.contains("super-secret-token"), "{debug}");
    assert!(!debug.contains("my-private-key"), "{debug}");

    let adapter = A2aAdapter::try_new(c).unwrap();
    let adapter_debug = format!("{adapter:?}");
    assert!(
        !adapter_debug.contains("super-secret-token"),
        "{adapter_debug}"
    );
    assert!(!adapter_debug.contains("my-private-key"), "{adapter_debug}");
}

#[test]
fn capabilities_report_remote_cancel_and_no_concurrency_cap() {
    let mut c = cfg("http://127.0.0.1:8080");
    c.tags = vec!["remote".into()];
    c.streaming = true;
    let caps = A2aAdapter::try_new(c).unwrap().capabilities();
    assert_eq!(caps.agent_id.as_str(), "a2a-test");
    assert_eq!(caps.name, "a2a-test-agent");
    assert!(caps.supports_streaming);
    assert!(caps.supports_cancellation);
    assert!(caps.confirms_remote_cancel);
    assert!(!caps.supports_tools);
    assert_eq!(caps.max_concurrency, None);
    assert_eq!(caps.tags, vec!["remote".to_owned()]);
}

#[test]
fn rejects_empty_ids_bad_urls_schemes_and_embedded_credentials() {
    let mut c = cfg("http://127.0.0.1:8080");
    c.agent_id = "".into();
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.name = "  ".into();
    assert_invalid(c);

    assert_invalid(cfg("not a url"));
    assert_invalid(cfg("ftp://example.com/"));
    assert_invalid(cfg("file:///etc/passwd"));
    assert_invalid(cfg("http://user:pass@example.com/"));
    assert_invalid(cfg("http://user@example.com/"));
    assert_invalid(strict_cfg("https://user:pass@example.com/"));

    let mut c = cfg("http://127.0.0.1:8080");
    c.rpc_path = "http://evil.example/rpc".into();
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.agent_card_path = "//evil.example/agent.json".into();
    assert_invalid(c);

    assert!(A2aAdapter::try_new(strict_cfg("https://agent.example.com/")).is_ok());
}

#[test]
fn strict_policy_blocks_http_private_ip_literals_and_localhost() {
    for url in [
        "http://agent.example.com/",
        "https://127.0.0.1/",
        "https://169.254.169.254/latest/meta-data",
        "https://[::1]/",
        "https://[::ffff:127.0.0.1]/",
        "https://[64:ff9b::127.0.0.1]/",
        "https://10.0.0.1/",
        "https://0x7f.1/",
        "https://localhost/",
        "https://localhost./",
        "https://api.localhost/",
    ] {
        assert_invalid(strict_cfg(url));
    }

    assert!(A2aAdapter::try_new(cfg("http://127.0.0.1:1234/")).is_ok());
    assert!(A2aAdapter::try_new(cfg("http://localhost:1234/")).is_ok());
}

#[test]
fn validate_url_applies_policy() {
    let strict = SsrfPolicy::strict();
    assert!(validate_url("https://8.8.8.8/", &strict).is_ok());
    assert!(validate_url("https://127.0.0.1/", &strict).is_err());
    assert!(validate_url("http://8.8.8.8/", &strict).is_err());
    assert!(validate_url("http://127.0.0.1/", &SsrfPolicy::default()).is_ok());
}

#[test]
fn rejects_reserved_crlf_and_invalid_headers() {
    for name in [
        "Host",
        "host",
        "Content-Length",
        "Transfer-Encoding",
        "Connection",
        "TE",
        "Trailer",
        "Upgrade",
        "Proxy-Connection",
        "Keep-Alive",
        "Idempotency-Key",
        "IDEMPOTENCY-KEY",
    ] {
        let mut c = cfg("http://127.0.0.1:8080");
        c.headers.insert(name.into(), "x".into());
        assert_invalid(c);
    }

    let mut c = cfg("http://127.0.0.1:8080");
    c.headers
        .insert("X-Test".into(), "ok\r\nInjected: yes".into());
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.headers.insert("X-Test\r\nInjected".into(), "v".into());
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.headers.insert("Bad Header".into(), "v".into());
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.headers.insert("X-Api-Key".into(), "fine".into());
    assert!(A2aAdapter::try_new(c).is_ok());
}

#[test]
fn validates_poll_bounds() {
    let mut c = cfg("http://127.0.0.1:8080");
    c.max_polls = 1;
    c.poll_interval = MIN_POLL_INTERVAL - Duration::from_millis(1);
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.max_polls = MAX_POLL_COUNT + 1;
    assert_invalid(c);

    let mut c = cfg("http://127.0.0.1:8080");
    c.max_polls = MAX_POLL_COUNT;
    c.poll_interval = MIN_POLL_INTERVAL;
    assert!(A2aAdapter::try_new(c).is_ok());

    let mut c = cfg("http://127.0.0.1:8080");
    c.max_polls = 0;
    c.poll_interval = Duration::ZERO;
    assert!(A2aAdapter::try_new(c).is_ok());
}

#[test]
fn blocked_ip_ranges_cover_spec() {
    let blocked = [
        "0.0.0.0",
        "0.1.2.3",
        "10.1.2.3",
        "100.64.0.1",
        "100.127.255.255",
        "127.0.0.1",
        "127.255.0.1",
        "169.254.169.254",
        "172.16.0.1",
        "172.31.255.255",
        "192.0.0.8",
        "192.0.2.1",
        "192.168.1.1",
        "198.18.0.1",
        "198.19.255.255",
        "198.51.100.7",
        "203.0.113.9",
        "224.0.0.1",
        "239.255.255.250",
        "240.0.0.1",
        "255.255.255.255",
        "::",
        "::1",
        "fc00::1",
        "fd12:3456::1",
        "fe80::1",
        "febf::1",
        "ff02::1",
        "64:ff9b::808:808",
        "64:ff9b:1::1",
        "2002:7f00:1::1",
        "2001:db8::1",
        "::ffff:127.0.0.1",
        "::ffff:10.0.0.1",
        "::127.0.0.1",
        "::8.8.8.8",
    ];
    for ip in blocked {
        let addr = IpAddr::from_str(ip).unwrap();
        assert!(is_blocked_ip(addr), "{ip} must be blocked");
    }

    let allowed = [
        "8.8.8.8",
        "1.1.1.1",
        "100.63.255.255",
        "100.128.0.1",
        "172.15.255.255",
        "172.32.0.1",
        "192.0.1.1",
        "198.17.255.255",
        "198.20.0.1",
        "223.255.255.255",
        "2606:4700:4700::1111",
        "2001:4860:4860::8888",
        "::ffff:8.8.8.8",
        "fec0::1",
    ];
    for ip in allowed {
        let addr = IpAddr::from_str(ip).unwrap();
        assert!(!is_blocked_ip(addr), "{ip} must be allowed");
    }
}

#[test]
fn blocked_hostnames() {
    assert!(is_blocked_host("localhost"));
    assert!(is_blocked_host("LOCALHOST"));
    assert!(is_blocked_host("localhost."));
    assert!(is_blocked_host("api.localhost"));
    assert!(is_blocked_host("api.localhost."));
    assert!(!is_blocked_host("localhost.example.com"));
    assert!(!is_blocked_host("notlocalhost"));
    assert!(!is_blocked_host("agent.example.com"));
}

struct FixedResolver(Vec<SocketAddr>);

impl Resolve for FixedResolver {
    fn resolve(&self, _name: Name) -> Resolving {
        let addrs = self.0.clone();
        Box::pin(async move { Ok(Box::new(addrs.into_iter()) as Addrs) })
    }
}

#[tokio::test]
async fn dns_resolver_filters_rebound_private_addresses() {
    let rebinding = SsrfDnsResolver::with_inner(Arc::new(FixedResolver(vec![
        "127.0.0.1:443".parse().unwrap(),
        "[::ffff:169.254.169.254]:443".parse().unwrap(),
    ])));
    let err = match rebinding
        .resolve(Name::from_str("rebind.example").unwrap())
        .await
    {
        Ok(_) => panic!("rebound private address must be rejected"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("blocked"), "{err}");

    let mixed = SsrfDnsResolver::with_inner(Arc::new(FixedResolver(vec![
        "10.0.0.5:443".parse().unwrap(),
        "8.8.8.8:443".parse().unwrap(),
    ])));
    let addrs: Vec<SocketAddr> = match mixed
        .resolve(Name::from_str("mixed.example").unwrap())
        .await
    {
        Ok(addrs) => addrs.collect(),
        Err(err) => panic!("public address must survive: {err}"),
    };
    assert_eq!(addrs, vec!["8.8.8.8:443".parse::<SocketAddr>().unwrap()]);

    let localhost = SsrfDnsResolver::with_inner(Arc::new(FixedResolver(vec!["8.8.8.8:443"
        .parse()
        .unwrap()])));
    assert!(localhost
        .resolve(Name::from_str("db.localhost").unwrap())
        .await
        .is_err());
}

#[tokio::test]
async fn dns_rejection_maps_to_invalid_request_through_reqwest() {
    let adapter = A2aAdapter::with_dns_resolver(
        strict_cfg("https://rebind.example"),
        Arc::new(FixedResolver(vec!["127.0.0.1:443".parse().unwrap()])),
    )
    .unwrap();
    let execution_id = ExecutionId::from("dns-block");

    let error = adapter
        .execute(
            AgentRequest::new("hello"),
            ExecutionContext::new(execution_id),
        )
        .await
        .unwrap_err();

    assert!(matches!(error, AgentError::InvalidRequest(_)), "{error:?}");
    assert_eq!(adapter.pending_cancel_counts().0, 0);
}
