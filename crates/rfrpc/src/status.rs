//! 客户端状态端点（可选，`[client] status_addr` 配置后启用）。
//!
//! 提供 `/`（状态页）、`/api/status`（JSON）、`/metrics`（Prometheus 文本）。
//! 仅只读、无鉴权：默认应绑定回环地址；绑定非回环时启动会打印警告。

use std::sync::Arc;
use std::time::{Duration, Instant};

use rfrp_common::config::{ClientConfig, CompressionLevel};
use rfrp_common::constants::STATUS_MAX_CONCURRENT_CONNECTIONS;
use rfrp_common::util::accept::AcceptRetry;
use rfrp_common::util::http::{html_escape, read_request_head, write_response, RequestHead};
use rfrp_common::util::ratelimit::{rate_limit_key, RateLimiter};
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use crate::metrics::ClientMetrics;

/// 状态端点主循环。
pub async fn run_status_server(
    listener: TcpListener,
    cfg: ClientConfig,
    metrics: Arc<ClientMetrics>,
    shutdown: CancellationToken,
) {
    // 与 Dashboard 对称的每 IP 限频（端点默认关闭且建议绑回环，此处仅兜底防刷）。
    let limiter = Arc::new(RateLimiter::new(100, Duration::from_secs(60)));
    // 并发上限：请求头/响应都带超时，但慢连接仍可能堆积任务。
    let concurrent = Arc::new(tokio::sync::Semaphore::new(
        STATUS_MAX_CONCURRENT_CONNECTIONS,
    ));
    // 每连接任务跟踪：退出时等待在途响应完成（最多 5s），避免句柄被直接丢弃。
    let tasks = rfrp_common::util::tasks::TaskGroup::new();
    // accept 出错不得结束循环：状态端点自行退出后，客户端进程仍会继续跑隧道，
    // 监控侧只会看到"状态端点没了"却无从判断原因。
    let mut retry = AcceptRetry::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        retry.record_ok();
                        let Ok(permit) = concurrent.clone().try_acquire_owned() else {
                            tracing::debug!(%peer, "status concurrency limit reached; dropping connection");
                            drop(stream);
                            continue;
                        };
                        let cfg = cfg.clone();
                        let metrics = metrics.clone();
                        let limiter = limiter.clone();
                        let tracker = tasks.clone();
                        tracker.spawn(async move {
                            let _permit = permit;
                            let _ = handle_request(stream, &cfg, &metrics, &limiter, peer).await;
                        });
                    }
                    Err(e) => {
                        let backoff = retry.record_err();
                        if retry.should_log() {
                            tracing::warn!(
                                consecutive = retry.consecutive(),
                                error = %e,
                                "status accept error; retrying"
                            );
                        }
                        tokio::time::sleep(backoff).await;
                    }
                }
            }
            _ = shutdown.cancelled() => {
                tracing::info!("status server shutting down");
                break;
            }
        }
    }
    let _ = tokio::time::timeout(Duration::from_secs(5), tasks.close_and_wait()).await;
}

async fn handle_request(
    mut stream: TcpStream,
    cfg: &ClientConfig,
    metrics: &Arc<ClientMetrics>,
    limiter: &RateLimiter,
    peer: std::net::SocketAddr,
) -> std::io::Result<()> {
    // 先读完请求头再限频：与 Dashboard 一致。否则被限频的连接会带着未读的
    // 请求数据直接关闭，Windows/Linux 都会发 RST，客户端拿到的是连接错误
    // 而不是 429 响应（限频本身生效但响应不可读）。
    let head = match read_request_head(
        &mut stream,
        std::time::Duration::from_secs(rfrp_common::constants::HTTP_HEAD_TIMEOUT),
    )
    .await?
    {
        Some(h) => h,
        None => return Ok(()),
    };

    let req = RequestHead::parse(&head);
    if req.framing_error || req.parse_error {
        return write_response(&mut stream, 400, "text/plain", "Bad Request\n", None).await;
    }
    let path = req.path;

    // /healthz：隧道健康检查（控制连接已登录 → 200；否则 503），供监控/守护进程使用。
    // 它不参与通用请求限流：探活与 `/metrics` 共用 100 次/分钟配额时，探活可能拿到 429，
    // 被守护进程误判为不健康。
    if path == "/healthz" {
        let (status, body) = if metrics.is_connected() {
            (200, "ok\n")
        } else {
            (503, "unhealthy: control connection down\n")
        };
        return write_response(
            &mut stream,
            status,
            "text/plain",
            body,
            Some("Cache-Control: no-store"),
        )
        .await;
    }

    if !limiter.allow(rate_limit_key(peer.ip()), Instant::now()) {
        return write_response(
            &mut stream,
            429,
            "text/plain",
            "Too Many Requests\n",
            Some("Retry-After: 60\r\n"),
        )
        .await;
    }

    match path.as_str() {
        "/" => {
            let body = render_html(cfg, metrics);
            write_response(&mut stream, 200, "text/html; charset=utf-8", &body, None).await
        }
        "/api/status" => {
            let body = serde_json::to_string_pretty(&status_json(cfg, metrics)).unwrap_or_default();
            write_response(&mut stream, 200, "application/json", &body, None).await
        }
        "/metrics" => {
            let body = metrics.render();
            write_response(&mut stream, 200, "text/plain; version=0.0.4", &body, None).await
        }
        _ => write_response(&mut stream, 404, "text/plain", "Not Found\n", None).await,
    }
}

fn status_json(cfg: &ClientConfig, metrics: &Arc<ClientMetrics>) -> serde_json::Value {
    let proxies: Vec<serde_json::Value> = cfg
        .proxies
        .iter()
        .map(|p| {
            let status = metrics.proxy_state(&p.name);
            let effective =
                CompressionLevel::from_wire(p.compression.wire().min(metrics.compression_max()))
                    .unwrap_or(CompressionLevel::Off);
            json!({
                "name": p.name,
                "kind": serde_json::to_value(p.r#type).unwrap_or_default(),
                "local": format_host_port(&p.local_ip, p.local_port),
                "remote_port": p.remote_port,
                "domains": p.custom_domains,
                "pool_size": p.pool_size,
                "compression": p.compression.as_str(),
                "compression_effective": effective.as_str(),
                "state": status.state.as_str(),
                "last_error": status.last_error,
            })
        })
        .collect();
    json!({
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": metrics.uptime_secs(),
        "connected": metrics.is_connected(),
        "rtt_ms": metrics.rtt_ms(),
        "server": format_host_port(&cfg.client.server_addr, cfg.client.server_port),
        "tls": cfg.client.tls_enable,
        "work_conn_tls": metrics.work_conn_tls(),
        "work_conn_tls_configured": cfg.client.work_conn_tls,
        "compression_max": metrics.compression_max(),
        "proxies": proxies,
        "metrics": {
            "reconnects_total": metrics.reconnects_total.load(std::sync::atomic::Ordering::Relaxed),
            "work_conns_total": metrics.work_conns_total.load(std::sync::atomic::Ordering::Relaxed),
            "work_conn_failures_total": metrics.work_conn_failures_total.load(std::sync::atomic::Ordering::Relaxed),
            "proxy_register_failures_total": metrics.proxy_register_failures_total.load(std::sync::atomic::Ordering::Relaxed),
            "proxy_register_retry_success_total": metrics.proxy_register_retry_success_total.load(std::sync::atomic::Ordering::Relaxed),
        },
    })
}

/// 拼接 `host:port`；IPv6 字面量加方括号，避免 `::1:8080` 之类的歧义。
fn format_host_port(host: &str, port: u16) -> String {
    let host = host.trim();
    if host.starts_with('[') {
        format!("{host}:{port}")
    } else if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn render_html(cfg: &ClientConfig, metrics: &Arc<ClientMetrics>) -> String {
    let rows: String = cfg
        .proxies
        .iter()
        .map(|p| {
            let status = metrics.proxy_state(&p.name);
            format!(
                "<tr><td>{}</td><td>{:?}</td><td>{}</td><td>{:?}</td><td>{}</td><td>{}</td></tr>",
                html_escape(&p.name),
                p.r#type,
                html_escape(&format_host_port(&p.local_ip, p.local_port)),
                p.remote_port,
                p.pool_size,
                html_escape(status.state.as_str())
            )
        })
        .collect();
    format!(
        "<html><head><title>rfrp client status</title>\
         <meta http-equiv=\"refresh\" content=\"5\"></head><body>\
         <h1>rfrp client <small>v{}</small></h1>\
         <p>server: {} | connected: {} | uptime: {}s</p>\
         <pre>{}</pre>\
         <h2>Proxies</h2>\
         <table border=1><tr><th>name</th><th>type</th><th>local</th><th>remote_port</th><th>pool</th><th>state</th></tr>{}</table>\
         </body></html>",
        env!("CARGO_PKG_VERSION"),
        html_escape(&format_host_port(
            &cfg.client.server_addr,
            cfg.client.server_port
        )),
        metrics.is_connected(),
        metrics.uptime_secs(),
        html_escape(&metrics.render()),
        rows
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rfrp_common::config::{ClientLogSection, ClientProxy, ClientSection};
    use rfrp_common::protocol::msg::ProxyType;

    #[test]
    fn status_json_includes_compression_levels() {
        let cfg = ClientConfig {
            client: ClientSection::default(),
            proxies: vec![ClientProxy {
                name: "ssh".into(),
                r#type: ProxyType::Tcp,
                local_ip: "127.0.0.1".into(),
                local_port: 22,
                remote_port: Some(6000),
                custom_domains: None,
                pool_size: 0,
                compression: CompressionLevel::High,
            }],
            log: ClientLogSection::default(),
        };
        let metrics = Arc::new(ClientMetrics::new());
        metrics.set_compression_max(1);
        let json = status_json(&cfg, &metrics);
        assert_eq!(json["compression_max"], 1);
        assert_eq!(json["proxies"][0]["compression"], "high");
        assert_eq!(json["proxies"][0]["compression_effective"], "low");
    }

    #[test]
    fn format_host_port_brackets_ipv6() {
        assert_eq!(format_host_port("127.0.0.1", 8080), "127.0.0.1:8080");
        assert_eq!(format_host_port("::1", 8080), "[::1]:8080");
        assert_eq!(format_host_port("[::1]", 8080), "[::1]:8080");
        assert_eq!(
            format_host_port("frp.example.com", 7000),
            "frp.example.com:7000"
        );
    }
}
