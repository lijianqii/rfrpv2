//! 客户端配置加载与校验单元测试。

use super::*;
use crate::config::CompressionLevel;

#[test]
fn tcp_proxy_compression_levels_parse() {
    for (value, expected) in [
        ("off", CompressionLevel::Off),
        ("low", CompressionLevel::Low),
        ("medium", CompressionLevel::Medium),
        ("high", CompressionLevel::High),
    ] {
        let p = proxy(&format!(
            r#"
            name = "ssh"
            type = "tcp"
            local_port = 22
            remote_port = 6000
            compression = "{value}"
        "#
        ));
        assert_eq!(p.compression, expected);
        p.validate().unwrap();
    }
}

#[test]
fn udp_proxy_compression_parses() {
    let p = proxy(
        r#"
        name = "rdp-udp"
        type = "udp"
        local_port = 3389
        remote_port = 6000
        compression = "high"
    "#,
    );
    assert_eq!(p.compression, CompressionLevel::High);
    p.validate().unwrap();
}

#[test]
fn vhost_proxy_rejects_compression() {
    let p = proxy(
        r#"
        name = "web"
        type = "http"
        local_port = 8080
        custom_domains = ["dev.example.com"]
        compression = "low"
    "#,
    );
    let err = p.validate().unwrap_err().to_string();
    assert!(err.contains("does not support compression"), "{err}");
}

#[test]
fn invalid_compression_value_is_rejected() {
    let err = toml::from_str::<ClientProxy>(
        r#"
        name = "ssh"
        type = "tcp"
        local_port = 22
        remote_port = 6000
        compression = "ultra"
    "#,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("compression") || err.contains("unknown variant"),
        "{err}"
    );
}

fn proxy(toml: &str) -> ClientProxy {
    toml::from_str(toml).unwrap()
}

#[test]
fn tcp_proxy_parses() {
    let p = proxy(
        r#"
        name = "ssh"
        type = "tcp"
        local_ip = "127.0.0.1"
        local_port = 22
        remote_port = 6000
    "#,
    );
    assert_eq!(p.name, "ssh");
    assert_eq!(p.r#type, ProxyType::Tcp);
    assert_eq!(p.remote_port, Some(6000));
    assert_eq!(p.pool_size, 1); // default
    p.validate().unwrap();
}

#[test]
fn unknown_proxy_type_is_rejected() {
    // 未知类型映射为 ProxyType::Unknown（而不是反序列化失败），客户端配置校验必须拒绝。
    let p: ClientProxy = toml::from_str(
        r#"
        name = "bad"
        type = "ftp"
        local_port = 22
        remote_port = 6000
    "#,
    )
    .unwrap();
    assert_eq!(p.r#type, ProxyType::Unknown);
    let err = p.validate().unwrap_err().to_string();
    assert!(err.contains("invalid type"), "{err}");
}

#[test]
fn invalid_log_config_is_rejected() {
    let text = r#"
        [client]
        server_addr = "127.0.0.1"
        server_port = 7000
        token = "x"
        work_conn_tls = false

        [log]
        format = "yaml"
    "#;
    let cfg: ClientConfig = toml::from_str(text).unwrap();
    assert!(
        cfg.validate().is_err(),
        "invalid log.format must fail validation"
    );
}

#[test]
fn token_longer_than_protocol_limit_rejected() {
    let token = "x".repeat(crate::constants::MAX_TOKEN_LEN + 1);
    let toml = format!(
        r#"
        [client]
        server_addr = "127.0.0.1"
        server_port = 7000
        token = "{token}"
        work_conn_tls = false
        "#
    );
    let cfg: ClientConfig = toml::from_str(&toml).unwrap();
    assert!(cfg.validate().is_err());
}

#[test]
fn tcp_proxy_rejects_remote_port_zero() {
    let p = ClientProxy {
        name: "ssh".into(),
        r#type: ProxyType::Tcp,
        local_ip: "127.0.0.1".into(),
        local_port: 22,
        remote_port: Some(0),
        custom_domains: None,
        pool_size: 1,
        compression: Default::default(),
    };
    assert!(p.validate().is_err(), "remote_port=0 must be rejected");
}

#[test]
fn pool_size_above_hard_max_is_rejected() {
    let p = proxy(
        r#"
        name = "ssh"
        type = "tcp"
        local_ip = "127.0.0.1"
        local_port = 22
        remote_port = 6000
        pool_size = 33
    "#,
    );
    let err = p
        .validate()
        .expect_err("pool_size above hard max must fail");
    assert!(err.to_string().contains("pool_size"), "{err}");
}

#[test]
fn http_proxy_requires_domains() {
    let p = proxy(
        r#"
        name = "web"
        type = "https"
        local_ip = "127.0.0.1"
        local_port = 8080
        custom_domains = ["dev.example.com"]
    "#,
    );
    assert_eq!(p.r#type, ProxyType::Https);
    p.validate().unwrap();
}

#[test]
fn normalize_lowercases_custom_domains() {
    // 域名统一小写，才能被服务端按小写 Host 路由命中（与 rfrps 注册入口一致）。
    let toml = r#"
        [client]
        server_addr = "127.0.0.1"
        server_port = 7000
        token = "secret"
        work_conn_tls = false

        [[proxy]]
        name = "web"
        type = "https"
        local_port = 8080
        custom_domains = ["Dev.Example.COM", "API.Example.com"]
    "#;
    let mut cfg: ClientConfig = toml::from_str(toml).unwrap();
    cfg.normalize();
    assert_eq!(
        cfg.proxies[0].custom_domains,
        Some(vec![
            "dev.example.com".to_string(),
            "api.example.com".to_string()
        ])
    );
    cfg.validate().unwrap();
}

#[test]
fn local_ip_accepts_hostname_and_rejects_empty() {
    // local_ip 允许域名（实际解析发生在建连时）。
    let p = proxy(
        r#"
        name = "db"
        type = "tcp"
        local_ip = "db.internal"
        local_port = 5432
        remote_port = 6001
    "#,
    );
    p.validate().unwrap();

    for bad in ["", "  ", "has space"] {
        let p = ClientProxy {
            name: "db".into(),
            r#type: ProxyType::Tcp,
            local_ip: bad.into(),
            local_port: 5432,
            remote_port: Some(6001),
            custom_domains: None,
            pool_size: 1,
            compression: Default::default(),
        };
        assert!(p.validate().is_err(), "local_ip '{bad}' must be rejected");
    }
}

#[test]
fn server_addr_rejects_empty() {
    let toml = r#"
        [client]
        server_addr = ""
        server_port = 7000
        token = "secret"
        work_conn_tls = false
    "#;
    let cfg: ClientConfig = toml::from_str(toml).unwrap();
    assert!(cfg.validate().is_err());
}

#[tokio::test]
async fn resolve_server_addr_handles_ip_literal_and_hostname() {
    use crate::config::ClientSection;

    // IP 字面量：直接使用，不做 DNS。
    let s = ClientSection {
        server_addr: "127.0.0.1".into(),
        server_port: 7000,
        ..Default::default()
    };
    assert_eq!(
        s.resolve_server_addr().await.unwrap(),
        "127.0.0.1:7000".parse().unwrap()
    );

    // 域名：走解析（localhost 由 hosts 提供，离线可用）。
    let s = ClientSection {
        server_addr: "localhost".into(),
        server_port: 7000,
        ..Default::default()
    };
    let addr = s.resolve_server_addr().await.unwrap();
    assert_eq!(addr.port(), 7000);
    assert!(addr.ip().is_loopback());
}

#[test]
fn http_without_domains_fails() {
    let p = proxy(
        r#"
        name = "web"
        type = "http"
        local_ip = "127.0.0.1"
        local_port = 8080
    "#,
    );
    assert!(p.validate().is_err());
}

#[test]
fn custom_domains_over_limit_fails() {
    let doms: Vec<String> = (0..17).map(|i| format!("d{i}.example.com")).collect();
    let p = ClientProxy {
        name: "web".into(),
        r#type: ProxyType::Http,
        local_ip: "127.0.0.1".into(),
        local_port: 80,
        remote_port: None,
        custom_domains: Some(doms),
        pool_size: 1,
        compression: Default::default(),
    };
    assert!(p.validate().is_err());
}

#[test]
fn custom_domains_at_limit_ok() {
    let doms: Vec<String> = (0..16).map(|i| format!("d{i}.example.com")).collect();
    let p = ClientProxy {
        name: "web".into(),
        r#type: ProxyType::Http,
        local_ip: "127.0.0.1".into(),
        local_port: 80,
        remote_port: None,
        custom_domains: Some(doms),
        pool_size: 1,
        compression: Default::default(),
    };
    p.validate().unwrap();
}

#[test]
fn work_conn_tls_requires_server_name() {
    // work_conn_tls=true 时即使 tls_enable=false 也需要 tls_server_name。
    let cfg = ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            token: "x".into(),
            work_conn_tls: true,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn work_conn_tls_default_error_names_the_field() {
    // work_conn_tls 默认 true：最小客户端配置（只写 server/token）会因缺少
    // tls_server_name 失败，报错需点名真实字段并给出改法。
    // 走 TOML 反序列化路径：`work_conn_tls` 的默认值由 serde default 提供
    // （derived Default 会给出 false，与用户实际配置路径不一致）。
    let cfg: ClientConfig = toml::from_str(
        r#"
        [client]
        server_addr = "s.example.com"
        server_port = 7000
        token = "x"
    "#,
    )
    .unwrap();
    let err = cfg.validate().unwrap_err().to_string();
    assert!(err.contains("work_conn_tls=true (default)"), "{err}");
    assert!(err.contains("work_conn_tls=false"), "{err}");
}

#[test]
fn heartbeat_secs_range_and_ordering_validated() {
    let base = r#"
        [client]
        server_addr = "s.example.com"
        server_port = 7000
        token = "secret"
        work_conn_tls = false
    "#;
    let cfg = |interval: Option<u64>, timeout: Option<u64>| -> ClientConfig {
        let mut c: ClientConfig = toml::from_str(base).unwrap();
        c.client.heartbeat_interval_secs = interval;
        c.client.heartbeat_timeout_secs = timeout;
        c
    };

    assert!(cfg(None, None).validate().is_ok());
    assert!(cfg(Some(5), Some(2)).validate().is_ok());
    let d = cfg(None, None);
    assert_eq!(d.client.heartbeat_interval().as_secs(), 30);
    assert_eq!(d.client.heartbeat_timeout().as_secs(), 10);
    let c = cfg(Some(2), Some(1));
    assert_eq!(c.client.heartbeat_interval().as_secs(), 2);
    assert_eq!(c.client.heartbeat_timeout().as_secs(), 1);

    assert!(cfg(Some(0), None).validate().is_err());
    assert!(cfg(Some(3601), None).validate().is_err());
    assert!(cfg(None, Some(0)).validate().is_err());
    assert!(cfg(Some(10), Some(10)).validate().is_err());
    assert!(cfg(Some(10), Some(11)).validate().is_err());
}

#[test]
fn tls_ca_file_missing_rejected() {
    let cfg = ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            token: "x".into(),
            tls_ca: Some("./definitely-missing-ca.pem".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn invalid_domain_rejected() {
    let p = ClientProxy {
        name: "web".into(),
        r#type: ProxyType::Http,
        local_ip: "127.0.0.1".into(),
        local_port: 80,
        remote_port: None,
        custom_domains: Some(vec!["-bad.example.com".into()]),
        pool_size: 1,
        compression: Default::default(),
    };
    assert!(p.validate().is_err());
}

#[test]
fn empty_token_rejected() {
    let cfg = ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(cfg.validate().is_err());
}

#[test]
fn duplicate_names_fails() {
    let cfg = ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            ..Default::default()
        },
        proxies: vec![
            ClientProxy {
                name: "a".into(),
                r#type: ProxyType::Tcp,
                local_ip: "127.0.0.1".into(),
                local_port: 22,
                remote_port: Some(6000),
                custom_domains: None,
                pool_size: 1,
                compression: Default::default(),
            },
            ClientProxy {
                name: "a".into(),
                r#type: ProxyType::Tcp,
                local_ip: "127.0.0.1".into(),
                local_port: 23,
                remote_port: Some(6001),
                custom_domains: None,
                pool_size: 1,
                compression: Default::default(),
            },
        ],
        log: Default::default(),
    };
    assert!(cfg.validate().is_err());
}

/// RDP 场景：客户端会把 UDP 发往与 TCP 相同的端口，因此 TCP 与 UDP 代理必须允许
/// 使用同一个 `remote_port`（两者是独立的端口空间）。
#[test]
fn tcp_and_udp_may_share_remote_port() {
    let cfg = ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            token: "x".into(),
            work_conn_tls: false,
            ..Default::default()
        },
        proxies: vec![
            ClientProxy {
                name: "rdp-tcp".into(),
                r#type: ProxyType::Tcp,
                local_ip: "127.0.0.1".into(),
                local_port: 3389,
                remote_port: Some(33890),
                custom_domains: None,
                pool_size: 2,
                compression: Default::default(),
            },
            ClientProxy {
                name: "rdp-udp".into(),
                r#type: ProxyType::Udp,
                local_ip: "127.0.0.1".into(),
                local_port: 3389,
                remote_port: Some(33890),
                custom_domains: None,
                pool_size: 0,
                compression: Default::default(),
            },
        ],
        log: Default::default(),
    };
    cfg.validate()
        .expect("TCP/UDP 共用 remote_port 必须通过校验（RDP 场景）");
}

#[test]
fn duplicate_remote_port_within_same_protocol_fails() {
    let proxy = |name: &str, t: ProxyType, remote: u16| ClientProxy {
        name: name.into(),
        r#type: t,
        local_ip: "127.0.0.1".into(),
        local_port: 22,
        remote_port: Some(remote),
        custom_domains: None,
        pool_size: 0,
        compression: Default::default(),
    };
    let cfg = |proxies| ClientConfig {
        client: ClientSection {
            server_addr: "s.example.com".into(),
            server_port: 7000,
            token: "x".into(),
            work_conn_tls: false,
            ..Default::default()
        },
        proxies,
        log: Default::default(),
    };

    // 同协议内重复端口仍必须拒绝。
    let err = cfg(vec![
        proxy("a", ProxyType::Tcp, 6000),
        proxy("b", ProxyType::Tcp, 6000),
    ])
    .validate()
    .unwrap_err()
    .to_string();
    assert!(err.contains("duplicate remote_port for tcp: 6000"), "{err}");

    let err = cfg(vec![
        proxy("a", ProxyType::Udp, 6001),
        proxy("b", ProxyType::Udp, 6001),
    ])
    .validate()
    .unwrap_err()
    .to_string();
    assert!(err.contains("duplicate remote_port for udp: 6001"), "{err}");

    // 不同类型、不同端口各自独立，不应互相影响。
    cfg(vec![
        proxy("a", ProxyType::Tcp, 6000),
        proxy("b", ProxyType::Udp, 6001),
    ])
    .validate()
    .expect("不同端口应通过");
}

#[test]
fn full_client_config_validates() {
    let toml = r#"
        [client]
        server_addr = "s.example.com"
        server_port = 7000
        token = "secret"
        work_conn_tls = false

        [[proxy]]
        name = "ssh"
        type = "tcp"
        local_port = 22
        remote_port = 6000

        [[proxy]]
        name = "web"
        type = "http"
        local_port = 8080
        custom_domains = ["dev.example.com"]
    "#;
    let cfg: ClientConfig = toml::from_str(toml).unwrap();
    // 关键回归保护：[[proxy]] 必须被解析为 proxies（曾因字段名 proxies vs TOML 键 proxy 不匹配而静默丢弃）。
    assert_eq!(cfg.proxies.len(), 2, "[[proxy]] entries must be parsed");
    assert_eq!(cfg.proxies[0].name, "ssh");
    assert_eq!(cfg.proxies[0].r#type, ProxyType::Tcp);
    assert_eq!(cfg.proxies[0].remote_port, Some(6000));
    assert_eq!(cfg.proxies[1].name, "web");
    assert_eq!(cfg.proxies[1].r#type, ProxyType::Http);
    assert_eq!(
        cfg.proxies[1].custom_domains,
        Some(vec!["dev.example.com".to_string()])
    );
    cfg.validate().unwrap();
}

/// 回归测试：明确断言 `[[proxy]]` 数组被解析且内容正确（不只检查解析成功）。
#[test]
fn proxy_array_not_silently_dropped() {
    let toml = r#"
        [client]
        server_addr = "127.0.0.1"
        server_port = 7000
        [[proxy]]
        name = "ssh"
        type = "tcp"
        local_port = 22
        remote_port = 6000
    "#;
    let cfg: ClientConfig = toml::from_str(toml).expect("parse");
    assert_eq!(cfg.proxies.len(), 1);
    let p = &cfg.proxies[0];
    assert_eq!(p.name, "ssh");
    assert_eq!(p.r#type, ProxyType::Tcp);
    assert_eq!(p.local_port, 22);
    assert_eq!(p.remote_port, Some(6000));
}

#[test]
fn tcp_keepalive_secs_range_validated() {
    let base = r#"
        [client]
        server_addr = "s.example.com"
        server_port = 7000
        token = "secret"
        work_conn_tls = false

        [[proxy]]
        name = "ssh"
        type = "tcp"
        local_port = 22
        remote_port = 6000
    "#;
    let cfg = |secs: u64| -> ClientConfig {
        let mut c: ClientConfig = toml::from_str(base).unwrap();
        c.client.tcp_keepalive_secs = Some(secs);
        c
    };
    assert!(cfg(3600).validate().is_ok());
    assert!(cfg(0).validate().is_ok(), "0 = disable is valid");
    assert!(cfg(30).validate().is_ok());
    assert!(
        cfg(3601).validate().is_err(),
        "out of range must be rejected"
    );
}

#[test]
fn malformed_toml_errors() {
    let r = toml::from_str::<ClientConfig>("this = = = not valid toml");
    assert!(r.is_err());
}

#[test]
fn wrong_field_type_errors() {
    // server_port 是 u16，给字符串必须报错（而非静默默认）。
    let toml = r#"
        [client]
        server_addr = "x"
        server_port = "7000"
    "#;
    assert!(toml::from_str::<ClientConfig>(toml).is_err());
}

#[test]
fn unknown_field_errors() {
    // deny_unknown_fields：TOML 键拼写错误应显式失败，而非静默忽略。
    let toml = r#"
        [client]
        server_addr = "x"
        server_port = 7000
        servere_addr_typo = "y"
    "#;
    assert!(toml::from_str::<ClientConfig>(toml).is_err());
}

#[test]
fn status_addr_port_zero_rejected() {
    let mut cfg = ClientConfig::default();
    cfg.client.server_addr = "127.0.0.1".into();
    cfg.client.server_port = 7000;
    cfg.client.token = "secret".into();
    cfg.client.work_conn_tls = false;
    cfg.client.status_addr = Some("127.0.0.1:0".into());
    assert!(
        cfg.validate().is_err(),
        "status_addr port 0 must be rejected"
    );
}

#[tokio::test]
async fn resolve_server_addrs_returns_all_candidates_and_accepts_brackets() {
    let s = ClientSection {
        server_addr: "localhost".into(),
        server_port: 7000,
        ..Default::default()
    };
    let addrs = s.resolve_server_addrs().await.unwrap();
    assert!(!addrs.is_empty());
    assert!(addrs.iter().all(|a| a.port() == 7000));

    let s = ClientSection {
        server_addr: "[::1]".into(),
        server_port: 7000,
        ..Default::default()
    };
    let addrs = s.resolve_server_addrs().await.unwrap();
    assert_eq!(addrs.len(), 1);
    assert!(addrs[0].ip().is_loopback());
}

#[test]
fn client_proxy_name_rejects_server_invalid_names() {
    let mk = |name: &str| ClientProxy {
        name: name.into(),
        r#type: ProxyType::Tcp,
        local_ip: "127.0.0.1".into(),
        local_port: 22,
        remote_port: Some(6000),
        custom_domains: None,
        pool_size: 0,
        compression: Default::default(),
    };
    assert!(mk("bad/name").validate().is_err());
    assert!(mk("bad name").validate().is_err());
    assert!(mk(&"x".repeat(MAX_PROXY_NAME_LEN + 1)).validate().is_err());
}
