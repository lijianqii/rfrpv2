//! 服务端运行指标（Prometheus 文本格式）。

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use std::borrow::Cow;
use std::fmt::Write as _;

/// 运行指标。计数器用 `Arc<Atomic*>`，便于多处共享。
pub struct Metrics {
    /// 进程启动时刻（用于 uptime 指标）。
    pub started: Instant,
    /// 主监听端口累计接受的 TCP 连接数（含控制/工作连接）。
    pub accepted_total: AtomicU64,
    /// accept 错误累计次数。
    pub accept_errors_total: AtomicU64,
    /// UDP 因待配对会话达到上限而丢弃的包数。
    pub udp_dropped_total: AtomicU64,
    /// 控制通道满导致心跳响应被丢弃的次数。
    pub heartbeat_resp_dropped_total: AtomicU64,
    /// 累计建立的 UDP 会话数（跨代理、跨会话清理保留）。
    pub udp_sessions_total: AtomicU64,
    /// 累计启用压缩的工作连接数。
    pub compressed_work_conns_total: AtomicU64,
    /// accept 循环当前是否正常（连续失败后置 false，恢复后置 true）。
    pub accepting: AtomicBool,
    /// 累计接受的 TCP/vhost 用户连接数（不含 UDP 会话）。
    pub total_connections: Arc<AtomicU64>,
    /// 当前活跃的 TCP/vhost 用户连接数（不含 UDP 会话）。
    pub active_connections: Arc<AtomicI64>,
    /// 累计上行字节（外部 -> 本地）。
    pub bytes_up: Arc<AtomicU64>,
    /// 累计下行字节（本地 -> 外部）。
    pub bytes_down: Arc<AtomicU64>,
    /// UDP 从客户端收到的字节（包含随后因背压/预算被丢弃的包）。
    pub udp_bytes_received_total: AtomicU64,
    /// UDP 实际成功入队、准备转发给工作连接的字节。
    pub udp_bytes_forwarded_total: AtomicU64,
}

/// 单个代理的累计统计（每代理指标与 Dashboard 用）。
/// 计数用 `Arc<Atomic*>`，便于与全局指标一起共享给 `CountingStream`。
pub struct ProxyStats {
    /// 归属会话 ID：同 run_id 重连时区分新旧会话，避免旧 cleanup 误删新统计。
    pub owner_session_id: String,
    /// 上行字节（外部 → 本地）。
    pub bytes_up: Arc<AtomicU64>,
    /// 下行字节（本地 → 外部）。
    pub bytes_down: Arc<AtomicU64>,
    /// 累计用户连接数。
    pub connections_total: Arc<AtomicU64>,
    /// 当前活跃用户连接数。
    pub active_connections: Arc<AtomicI64>,
}

impl Default for ProxyStats {
    fn default() -> Self {
        Self {
            owner_session_id: String::new(),
            bytes_up: Arc::new(AtomicU64::new(0)),
            bytes_down: Arc::new(AtomicU64::new(0)),
            connections_total: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicI64::new(0)),
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            accepted_total: AtomicU64::new(0),
            accept_errors_total: AtomicU64::new(0),
            udp_dropped_total: AtomicU64::new(0),
            heartbeat_resp_dropped_total: AtomicU64::new(0),
            udp_sessions_total: AtomicU64::new(0),
            compressed_work_conns_total: AtomicU64::new(0),
            accepting: AtomicBool::new(true),
            total_connections: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicI64::new(0)),
            bytes_up: Arc::new(AtomicU64::new(0)),
            bytes_down: Arc::new(AtomicU64::new(0)),
            udp_bytes_received_total: AtomicU64::new(0),
            udp_bytes_forwarded_total: AtomicU64::new(0),
        }
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// 记录一次成功 accept。
    pub fn inc_accepted(&self) {
        self.accepted_total.fetch_add(1, Ordering::Relaxed);
        self.accepting.store(true, Ordering::Relaxed);
    }

    /// 记录一次 accept 错误。
    pub fn inc_accept_error(&self) {
        self.accept_errors_total.fetch_add(1, Ordering::Relaxed);
        self.accepting.store(false, Ordering::Relaxed);
    }

    /// 记录一次因 UDP pending 上限而丢弃的包。
    pub fn inc_udp_dropped(&self) {
        self.udp_dropped_total.fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一次控制通道满导致心跳响应被丢弃。
    pub fn inc_heartbeat_resp_dropped(&self) {
        self.heartbeat_resp_dropped_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// accept 循环是否正常（供 /healthz 与指标使用）。
    pub fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Relaxed)
    }

    /// 进程已运行秒数。
    pub fn uptime_secs(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    /// 渲染为 Prometheus 文本格式（仅进程计数器；gauge 由 [`crate::metrics::render_prometheus`] 补充）。
    ///
    /// `rtt_ms` 由调用方传入（逐会话 RTT 的最大值，见 [`crate::state::ServerState::rtt_ms`]）：
    /// RTT 逐会话维护，不属于进程级计数器。
    pub fn render(&self, rtt_ms: u64) -> String {
        format!(
            "# HELP rfrp_connections_total Total accepted TCP/vhost user connections (UDP sessions: rfrp_udp_sessions).\n\
             # TYPE rfrp_connections_total counter\n\
             rfrp_connections_total {}\n\
             # HELP rfrp_active_connections Active TCP/vhost user connections (UDP sessions: rfrp_udp_sessions).\n\
             # TYPE rfrp_active_connections gauge\n\
             rfrp_active_connections {}\n\
             # TYPE rfrp_bytes_up_total counter\n\
             rfrp_bytes_up_total {}\n\
             # TYPE rfrp_bytes_down_total counter\n\
             rfrp_bytes_down_total {}\n\
             # HELP rfrp_udp_bytes_received_total UDP bytes received from clients (includes dropped datagrams).\n\
             # TYPE rfrp_udp_bytes_received_total counter\n\
             rfrp_udp_bytes_received_total {}\n\
             # HELP rfrp_udp_bytes_forwarded_total UDP bytes successfully queued for work connections.\n\
             # TYPE rfrp_udp_bytes_forwarded_total counter\n\
             rfrp_udp_bytes_forwarded_total {}\n\
             # HELP rfrp_rtt_ms Control connection round-trip time in milliseconds (0 = unknown); max across active sessions.\n\
             # TYPE rfrp_rtt_ms gauge\n\
             rfrp_rtt_ms {}\n\
             # HELP rfrp_accepted_total Accepted TCP connections on the control port.\n\
             # TYPE rfrp_accepted_total counter\n\
             rfrp_accepted_total {}\n\
             # HELP rfrp_accept_errors_total Accept errors.\n\
             # TYPE rfrp_accept_errors_total counter\n\
             rfrp_accept_errors_total {}\n\
             # HELP rfrp_udp_dropped_total UDP datagrams dropped (pending session limit or session backpressure).\n\
             # TYPE rfrp_udp_dropped_total counter\n\
             rfrp_udp_dropped_total {}\n\
             # HELP rfrp_heartbeat_resp_dropped_total Heartbeat responses dropped because the control channel was full.\n\
             # TYPE rfrp_heartbeat_resp_dropped_total counter\n\
             rfrp_heartbeat_resp_dropped_total {}\n\
             # HELP rfrp_udp_sessions_total Total established UDP sessions.\n\
             # TYPE rfrp_udp_sessions_total counter\n\
             rfrp_udp_sessions_total {}\n\
             # HELP rfrp_compressed_work_conns_total Work connections using compression.\n\
             # TYPE rfrp_compressed_work_conns_total counter\n\
             rfrp_compressed_work_conns_total {}\n\
             # HELP rfrp_accepting Whether the accept loop is healthy (1/0).\n\
             # TYPE rfrp_accepting gauge\n\
             rfrp_accepting {}\n",
            self.total_connections.load(Ordering::Relaxed),
            self.active_connections.load(Ordering::Relaxed),
            self.bytes_up.load(Ordering::Relaxed),
            self.bytes_down.load(Ordering::Relaxed),
            self.udp_bytes_received_total.load(Ordering::Relaxed),
            self.udp_bytes_forwarded_total.load(Ordering::Relaxed),
            rtt_ms,
            self.accepted_total.load(Ordering::Relaxed),
            self.accept_errors_total.load(Ordering::Relaxed),
            self.udp_dropped_total.load(Ordering::Relaxed),
            self.heartbeat_resp_dropped_total.load(Ordering::Relaxed),
            self.udp_sessions_total.load(Ordering::Relaxed),
            self.compressed_work_conns_total.load(Ordering::Relaxed),
            u8::from(self.is_accepting()),
        )
    }
}

/// 渲染完整 Prometheus 文本：进程计数器（[`Metrics::render`]）+ 实时 gauge。
pub fn render_prometheus(state: &crate::state::ServerState) -> String {
    let g = state.gauges();
    let mut out = state.metrics.render(state.rtt_ms());
    let active_sessions =
        state.metrics.active_connections.load(Ordering::Relaxed) + g.udp_sessions as i64;
    let data_sessions_total = state.metrics.total_connections.load(Ordering::Relaxed)
        + state.metrics.udp_sessions_total.load(Ordering::Relaxed);
    out.push_str(&format!(
        "# HELP rfrp_uptime_seconds Process uptime in seconds.\n\
         # TYPE rfrp_uptime_seconds gauge\n\
         rfrp_uptime_seconds {}\n\
         # HELP rfrp_sessions Active control sessions.\n\
         # TYPE rfrp_sessions gauge\n\
         rfrp_sessions {}\n\
         # HELP rfrp_proxies Registered proxies.\n\
         # TYPE rfrp_proxies gauge\n\
         rfrp_proxies {}\n\
         # HELP rfrp_pending_work User connections waiting for a work connection.\n\
         # TYPE rfrp_pending_work gauge\n\
         rfrp_pending_work {}\n\
         # HELP rfrp_udp_sessions Active UDP sessions.\n\
         # TYPE rfrp_udp_sessions gauge\n\
         rfrp_udp_sessions {}\n\
         # HELP rfrp_active_sessions Active data-plane user sessions (TCP/vhost connections + UDP sessions).\n\
         # TYPE rfrp_active_sessions gauge\n\
         rfrp_active_sessions {}\n\
         # HELP rfrp_data_sessions_total Total accepted data-plane user sessions (TCP/vhost connections + established UDP sessions).\n\
         # TYPE rfrp_data_sessions_total counter\n\
         rfrp_data_sessions_total {}\n\
         # HELP rfrp_pooled_work_conns Idle pooled work connections.\n\
         # TYPE rfrp_pooled_work_conns gauge\n\
         rfrp_pooled_work_conns {}\n",
        state.metrics.uptime_secs(),
        g.sessions,
        g.proxies,
        g.pending_work,
        g.udp_sessions,
        active_sessions,
        data_sessions_total,
        g.pooled_work_conns,
    ));
    // 每代理指标（标签为代理名；名字已在注册时校验，无空白/斜杠）。
    let mut stats: Vec<(String, Arc<ProxyStats>)> = state
        .proxy_stats
        .lock()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    stats.sort_by(|a, b| a.0.cmp(&b.0));
    if !stats.is_empty() {
        out.push_str(
            "# HELP rfrp_proxy_bytes_up_total Bytes from external users to local service (per proxy).\n\
             # TYPE rfrp_proxy_bytes_up_total counter\n",
        );
        for (name, st) in &stats {
            // `write!` 直接写入目标串，避免每行一个临时 String（代理多时每轮渲染可省数百次分配）。
            let _ = writeln!(
                out,
                "rfrp_proxy_bytes_up_total{{proxy=\"{}\"}} {}",
                escape_label(name),
                st.bytes_up.load(Ordering::Relaxed)
            );
        }
        out.push_str(
            "# HELP rfrp_proxy_bytes_down_total Bytes from local service to external users (per proxy).\n\
             # TYPE rfrp_proxy_bytes_down_total counter\n",
        );
        for (name, st) in &stats {
            let _ = writeln!(
                out,
                "rfrp_proxy_bytes_down_total{{proxy=\"{}\"}} {}",
                escape_label(name),
                st.bytes_down.load(Ordering::Relaxed)
            );
        }
        out.push_str(
            "# HELP rfrp_proxy_connections_total User connections accepted (per proxy).\n\
             # TYPE rfrp_proxy_connections_total counter\n",
        );
        for (name, st) in &stats {
            let _ = writeln!(
                out,
                "rfrp_proxy_connections_total{{proxy=\"{}\"}} {}",
                escape_label(name),
                st.connections_total.load(Ordering::Relaxed)
            );
        }
        out.push_str(
            "# HELP rfrp_proxy_active_connections Active user connections (per proxy).\n\
             # TYPE rfrp_proxy_active_connections gauge\n",
        );
        for (name, st) in &stats {
            let _ = writeln!(
                out,
                "rfrp_proxy_active_connections{{proxy=\"{}\"}} {}",
                escape_label(name),
                st.active_connections.load(Ordering::Relaxed)
            );
        }
    }
    out
}

/// Prometheus 标签值转义（反斜杠、双引号、换行）。
///
/// 绝大多数代理名无需转义，此时直接借用原串，避免每次渲染为每个标签分配一份 String。
fn escape_label(v: &str) -> Cow<'_, str> {
    if v.contains(['\\', '"', '\n']) {
        Cow::Owned(
            v.replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n"),
        )
    } else {
        Cow::Borrowed(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_contains_all_metrics() {
        let m = Metrics::new();
        m.total_connections.fetch_add(3, Ordering::Relaxed);
        let text = m.render(0);
        assert!(text.contains("rfrp_connections_total 3"));
        assert!(text.contains("rfrp_active_connections"));
        assert!(text.contains("rfrp_bytes_up_total"));
        assert!(text.contains("rfrp_bytes_down_total"));
        assert!(text.contains("rfrp_udp_bytes_received_total"));
        assert!(text.contains("rfrp_udp_bytes_forwarded_total"));
        assert!(text.contains("rfrp_udp_sessions_total"));
        assert!(text.contains("rfrp_compressed_work_conns_total"));
    }

    #[test]
    fn render_prometheus_includes_gauges_and_uptime() {
        let state = crate::state::ServerState::new();
        let text = render_prometheus(&state);
        for needle in [
            "rfrp_uptime_seconds",
            "rfrp_sessions 0",
            "rfrp_proxies 0",
            "rfrp_pending_work 0",
            "rfrp_udp_sessions 0",
            "rfrp_udp_sessions_total 0",
            "rfrp_active_sessions 0",
            "rfrp_data_sessions_total 0",
            "rfrp_pooled_work_conns 0",
            "rfrp_connections_total",
            "rfrp_bytes_up_total",
        ] {
            assert!(text.contains(needle), "missing {needle} in:\n{text}");
        }
    }

    #[test]
    fn render_reflects_all_counter_values() {
        // 渲染文本应包含各计数器的实际数值（Prometheus 兼容）。
        let m = Metrics::new();
        m.total_connections.fetch_add(10, Ordering::Relaxed);
        m.active_connections.fetch_add(4, Ordering::Relaxed);
        m.bytes_up.fetch_add(1024, Ordering::Relaxed);
        m.bytes_down.fetch_add(2048, Ordering::Relaxed);
        m.udp_sessions_total.fetch_add(7, Ordering::Relaxed);
        let text = m.render(0);
        assert!(text.contains("rfrp_connections_total 10"));
        assert!(text.contains("rfrp_active_connections 4"));
        assert!(text.contains("rfrp_bytes_up_total 1024"));
        assert!(text.contains("rfrp_bytes_down_total 2048"));
        assert!(text.contains("rfrp_udp_sessions_total 7"));
        assert!(text.contains("# TYPE rfrp_connections_total counter"));
        assert!(text.contains("# TYPE rfrp_active_connections gauge"));
    }

    #[test]
    fn aggregates_tcp_connections_and_udp_sessions() {
        let state = crate::state::ServerState::new();
        state.metrics.active_connections.store(2, Ordering::Relaxed);
        state.metrics.total_connections.store(5, Ordering::Relaxed);
        state.metrics.udp_sessions_total.store(3, Ordering::Relaxed);
        let text = render_prometheus(&state);
        assert!(
            text.contains("rfrp_active_sessions 2"),
            "active TCP (2) + active UDP (0) expected:\n{text}"
        );
        assert!(
            text.contains("rfrp_data_sessions_total 8"),
            "total TCP (5) + total UDP (3) expected:\n{text}"
        );
    }
}

#[cfg(test)]
mod proxy_stats_tests {
    use super::*;

    #[test]
    fn per_proxy_metrics_render_with_labels() {
        let state = crate::state::ServerState::new();
        let st = state.proxy_stats_for("ssh-61");
        st.bytes_up.fetch_add(100, Ordering::Relaxed);
        st.bytes_down.fetch_add(200, Ordering::Relaxed);
        st.connections_total.fetch_add(3, Ordering::Relaxed);
        st.active_connections.fetch_add(1, Ordering::Relaxed);

        let text = render_prometheus(&state);
        assert!(
            text.contains("rfrp_proxy_bytes_up_total{proxy=\"ssh-61\"} 100"),
            "{text}"
        );
        assert!(
            text.contains("rfrp_proxy_bytes_down_total{proxy=\"ssh-61\"} 200"),
            "{text}"
        );
        assert!(
            text.contains("rfrp_proxy_connections_total{proxy=\"ssh-61\"} 3"),
            "{text}"
        );
        assert!(
            text.contains("rfrp_proxy_active_connections{proxy=\"ssh-61\"} 1"),
            "{text}"
        );

        // 会话清理后指标消失。
        state.remove_proxy_stats(&["ssh-61".to_string()], "");
        let text = render_prometheus(&state);
        assert!(!text.contains("rfrp_proxy_bytes_up_total{"), "{text}");
    }

    #[test]
    fn label_escaping() {
        assert_eq!(escape_label("a\"b"), "a\\\"b");
        assert_eq!(escape_label("a\\b"), "a\\\\b");
    }

    #[test]
    fn rtt_metric_reports_worst_session() {
        // `rfrp_rtt_ms` 取所有活跃会话的最大值（最差链路），而不是被最后回包的会话覆盖。
        let state = crate::state::ServerState::new();
        let s1 = crate::control::test_session("m1");
        let s2 = crate::control::test_session("m2");
        state.sessions.lock().insert("m1".into(), s1.clone());
        state.sessions.lock().insert("m2".into(), s2.clone());
        s1.rtt_ms.store(12, Ordering::Relaxed);
        s2.rtt_ms.store(45, Ordering::Relaxed);

        let text = render_prometheus(&state);
        assert!(text.contains("rfrp_rtt_ms 45"), "{text}");
    }
}
