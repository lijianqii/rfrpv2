//! 服务端主控：监听 accept 循环，按首帧区分控制/工作连接。

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rfrp_common::config::ServerConfig;
use rfrp_common::constants::{
    FIRST_FRAME_TIMEOUT, SERVER_ALIVE_LOG_INTERVAL, TLS_HANDSHAKE_TIMEOUT, WORK_CONN_TIMEOUT_RFRPS,
};
use rfrp_common::crypto::{ServerTls, ServerTlsStream};
use rfrp_common::error::{Error, Result};
use rfrp_common::protocol::frame::read_one_frame;
use rfrp_common::protocol::msg::{MSG_LOGIN, MSG_START_WORK_CONN};
use rfrp_common::util::accept::AcceptRetry;
use rfrp_common::util::signal::spawn_signal_watcher;
use rfrp_common::util::stream::BoxedStream;
use rfrp_common::util::tcp::configure_tcp_stream;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::control;
use crate::work;

use crate::state::ServerState;

/// rfrps 服务端实例。
pub struct Server {
    config: Arc<ServerConfig>,
    listener: TcpListener,
    /// 控制口实际地址（构造时解析一次，避免 `local_addr().unwrap()`）。
    local_addr: SocketAddr,
    state: Arc<ServerState>,
    /// 优雅退出宽限期：停止接收后等待在途连接结束的最长时间（§14.4）。
    grace: Duration,
    /// 心跳参数（来自配置，缺省 30s 间隔 / 10s 超时，见 §8.3）。
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
    /// 控制/工作连接 TLS acceptor（按配置按需加载）。
    tls: Option<ServerTls>,
    /// HTTP vhost 监听（可选）。
    vhost_http: Option<TcpListener>,
    /// HTTPS vhost 监听 + TLS acceptor（可选）。
    vhost_https: Option<(TcpListener, ServerTls)>,
    /// Dashboard 监听（可选）。
    dashboard: Option<TcpListener>,
}

impl Server {
    /// 绑定 `config.server.bind_addr:bind_port`。`bind_port=0` 由 OS 分配。
    pub async fn new(config: ServerConfig) -> Result<Self> {
        // 用 `(host, port)` 元组形式绑定：允许 `bind_addr` 为域名（如 `localhost`），
        // 与 vhost / 代理端口监听保持一致。
        let bind = format!("{}:{}", config.server.bind_addr, config.server.bind_port);
        let listener =
            TcpListener::bind((config.server.bind_addr.as_str(), config.server.bind_port))
                .await
                .map_err(|e| bind_error("control listener", &bind, e))?;
        // 代理 / vhost / UDP 监听复用控制口的实际 IP，避免每次注册都解析 bind_addr
        // （域名解析可能阻塞控制读循环）。
        let local_addr = listener.local_addr()?;
        let bind_ip = local_addr.ip();
        let vhost_http =
            bind_optional(&config.server.bind_addr, config.proxy.vhost_http_port).await?;
        let dashboard = bind_dashboard(&config).await?;
        let vhost_https = bind_vhost_https(&config).await?;
        let tls = load_control_tls(&config)?;
        // 在 config 移入 Arc 之前取出生效的心跳参数。
        let heartbeat_interval = config.server.heartbeat_interval();
        let heartbeat_timeout = config.server.heartbeat_timeout();
        let grace = config.server.grace();
        let state = ServerState::with_bind_ip(bind_ip);
        state.configure_limits(&config);
        Ok(Self {
            config: Arc::new(config),
            listener,
            local_addr,
            state,
            grace,
            heartbeat_interval,
            heartbeat_timeout,
            tls,
            vhost_http,
            vhost_https,
            dashboard,
        })
    }

    /// 实际监听地址（含 OS 分配的端口）。
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// 覆盖最大并发用户连接数（主要用于测试）。
    pub fn with_max_active(self, max: i64) -> Self {
        self.state.max_active.store(max, Ordering::Relaxed);
        self
    }

    /// 覆盖优雅退出宽限期（主要用于测试）。
    pub fn with_grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }

    /// 返回可被外部触发的退出令牌（终止信号处理器与测试共用）。
    pub fn shutdown_token(&self) -> CancellationToken {
        self.state.shutdown.clone()
    }

    /// accept 循环：每条连接派生一个任务。
    /// 收到退出信号（Ctrl+C / SIGTERM / 令牌取消）后停止接收新连接，
    /// 在 grace 宽限期内让在途连接自然结束，超时后由任务取消/进程退出强制关闭（§14.4）。
    pub async fn run(self) -> Result<()> {
        let shutdown = self.state.shutdown.clone();
        let tls = self.tls.clone();
        let vhost_http = self.vhost_http;
        let vhost_https = self.vhost_https;
        let dashboard = self.dashboard;
        let dashboard_cfg = self.config.dashboard.clone();
        let trusted_proxies: Arc<Vec<std::net::IpAddr>> = Arc::new(
            self.config
                .server
                .trusted_proxies
                .iter()
                .filter_map(|p| match p.parse() {
                    Ok(ip) => Some(ip),
                    Err(_) => {
                        tracing::warn!(value = %p, "ignoring invalid trusted_proxies entry");
                        None
                    }
                })
                .collect(),
        );
        let config = self.config.clone();
        let heartbeat_interval = self.heartbeat_interval;
        let heartbeat_timeout = self.heartbeat_timeout;
        let mut tasks = JoinSet::new();
        // 监听 OS 终止信号，触发统一退出令牌。
        let sig = spawn_signal_watcher(shutdown.clone());
        // HTTP vhost 监听循环（可选）。
        if let Some(listener) = vhost_http {
            let state = self.state.clone();
            let shutdown = shutdown.clone();
            tasks.spawn(async move {
                crate::vhost::run_http_vhost(listener, state, shutdown).await;
            });
        }
        // Dashboard 监听循环（可选）。
        if let (Some(listener), Some(cfg)) = (dashboard, dashboard_cfg) {
            let state = self.state.clone();
            let shutdown = shutdown.clone();
            tasks.spawn(async move {
                crate::dashboard::run_dashboard(listener, cfg, trusted_proxies, state, shutdown)
                    .await;
            });
        }
        // HTTPS vhost 监听循环（可选）。
        if let Some((listener, tls)) = vhost_https {
            let state = self.state.clone();
            let shutdown = shutdown.clone();
            tasks.spawn(async move {
                crate::vhost::run_https_vhost(listener, tls, state, shutdown).await;
            });
        }
        // 存活摘要：周期性输出计数，便于区分"进程卡死"与"网络不可达"
        // （客户端连不上时，看 accepted_total 是否增长即可判断 SYN 是否到达）。
        {
            let state = self.state.clone();
            let sd = shutdown.clone();
            tasks.spawn(async move {
                let mut iv = tokio::time::interval(Duration::from_secs(SERVER_ALIVE_LOG_INTERVAL));
                iv.tick().await; // 消耗首次立即 tick
                loop {
                    tokio::select! {
                        _ = iv.tick() => {
                            let g = state.gauges();
                            tracing::info!(
                                uptime_secs = state.metrics.uptime_secs(),
                                accepted_total = state.metrics.accepted_total.load(Ordering::Relaxed),
                                accept_errors_total = state.metrics.accept_errors_total.load(Ordering::Relaxed),
                                sessions = g.sessions,
                                proxies = g.proxies,
                                active_connections = state.metrics.active_connections.load(Ordering::Relaxed),
                                "rfrps alive"
                            );
                        }
                        _ = sd.cancelled() => break,
                    }
                }
            });
        }
        // 待处理工作连接超时清理：单周期扫描整张表，替代"每个用户连接派生一个 sleep
        // 任务"（高连接速率下后者会累积大量睡眠任务）。扫描周期 1s，超时取
        // WORK_CONN_TIMEOUT_RFRPS，实际清理时间落在 [timeout, timeout+1s]。
        {
            let state = self.state.clone();
            let sd = shutdown.clone();
            tasks.spawn(async move {
                let timeout = Duration::from_secs(WORK_CONN_TIMEOUT_RFRPS);
                let mut iv = tokio::time::interval(Duration::from_secs(1));
                iv.tick().await; // 消耗首次立即 tick
                loop {
                    tokio::select! {
                        _ = iv.tick() => {
                            let n = crate::listener::sweep_expired_pending(&state, timeout).await;
                            if n > 0 {
                                tracing::debug!(count = n, "closed timed-out pending user connections");
                            }
                        }
                        _ = sd.cancelled() => break,
                    }
                }
            });
        }
        // 与代理/vhost/Dashboard 共用同一套退避策略；区别是主监听连续失败达到阈值后
        // 判定不可恢复，进程以非零码退出交服务管理器重启（见 util::accept 说明）。
        let mut accept_retry = AcceptRetry::new();
        loop {
            tokio::select! {
                res = self.listener.accept() => {
                    match res {
                        Ok((stream, peer)) => {
                            accept_retry.record_ok();
                            self.state.metrics.inc_accepted();
                            if let Err(e) = configure_tcp_stream(&stream) {
                                tracing::warn!(%peer, error = %e, "failed to configure TCP stream");
                            }
                            let state = self.state.clone();
                            let config = config.clone();
                            let tls = tls.clone();
                            tracing::debug!(%peer, "accepted connection");
                            tasks.spawn(async move {
                                if let Err(e) = handle_connection(
                                    stream,
                                    state,
                                    config,
                                    tls,
                                    Duration::from_secs(FIRST_FRAME_TIMEOUT),
                                    heartbeat_interval,
                                    heartbeat_timeout,
                                )
                                .await
                                {
                                    // 对端行为（RST/EOF/协议不符）属预期噪声，降为 debug；
                                    // 其余才是需要关注的异常。
                                    if is_expected_peer_error(&e) {
                                        tracing::debug!(%peer, error = %e, "connection closed by peer");
                                    } else {
                                        tracing::warn!(%peer, error = %e, "connection error");
                                    }
                                }
                            });
                        }
                        Err(e) => {
                            // 瞬时错误（对端握手期重置、fd 耗尽等）不应终止 accept 循环：
                            // 退避重试，避免"服务端仍在运行却不再接受连接"的静默故障。
                            let backoff = accept_retry.record_err();
                            self.state.metrics.inc_accept_error();
                            if accept_retry.should_log() {
                                tracing::warn!(
                                    consecutive = accept_retry.consecutive(),
                                    error = %e,
                                    "accept error; retrying"
                                );
                            }
                            if accept_retry.is_fatal() {
                                tracing::error!(
                                    consecutive = accept_retry.consecutive(),
                                    "accept loop failed repeatedly; exiting for supervisor restart"
                                );
                                self.state.shutdown.cancel();
                                let _ = tokio::time::timeout(
                                    self.grace,
                                    self.state.data_tasks.close_and_wait(),
                                )
                                .await;
                                sig.abort();
                                return Err(Error::Other("accept loop failed repeatedly".into()));
                            }
                            tokio::time::sleep(backoff).await;
                        }
                    }
                }
                // 回收已完成任务：JoinSet 会保留已完成任务的条目直到被 join，
                // 长期运行下按连接数累积（实测约 257B/连接）。此处持续回收。
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
                _ = shutdown.cancelled() => {
                    tracing::info!("shutdown signal received; draining in-flight connections");
                    break;
                }
            }
        }
        // 优雅期：等待在途连接任务自然结束；无在途任务时立即返回，超时后强制返回。
        // 先关闭 tracker，禁止退出阶段再登记新数据面任务。
        self.state.data_tasks.close();
        let deadline = Instant::now() + self.grace;
        while !tasks.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            if tokio::time::timeout(remaining, tasks.join_next())
                .await
                .is_err()
            {
                break;
            }
        }
        // 池命中桥接、vhost/Dashboard 每连接任务、代理/UDP 监听都在 tracker 中。
        if !self.state.data_tasks.is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(remaining, self.state.data_tasks.close_and_wait()).await;
        }
        sig.abort();
        Ok(())
    }
}

/// 连接处理失败是否属于"对端行为"（RST/EOF/协议不符等预期噪声）。
///
/// 这类失败降为 `debug`：端口扫描、健康检查、客户端本地服务不可用时
/// "连上即关"都会产生它们，按 `warn` 记录会把真正的异常淹没。
fn is_expected_peer_error(e: &Error) -> bool {
    match e {
        Error::Io(io) => matches!(
            io.kind(),
            std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::TimedOut
        ),
        // 帧格式/版本/JSON 不符：对方不是 rfrp 客户端（扫描器、误连）。
        Error::Protocol(_) => true,
        _ => false,
    }
}

/// 绑定可选监听端口（`None` = 该监听未启用）。
async fn bind_optional(bind_addr: &str, port: Option<u16>) -> Result<Option<TcpListener>> {
    match port {
        Some(port) => {
            let addr = format!("{bind_addr}:{port}");
            let listener = TcpListener::bind((bind_addr, port))
                .await
                .map_err(|e| bind_error("http vhost listener", &addr, e))?;
            Ok(Some(listener))
        }
        None => Ok(None),
    }
}

/// 绑定失败时带上"绑到哪个地址"的上下文。
///
/// 否则日志只剩 `address already in use`，多监听场景下无法定位是控制口、vhost 还是
/// Dashboard 端口冲突。
fn bind_error(what: &str, addr: &str, e: std::io::Error) -> Error {
    Error::Other(format!(
        "failed to bind {what} {addr}: {}",
        rfrp_common::error::describe_io_error(&e)
    ))
}

/// Dashboard 监听（可选）。地址格式已在配置校验阶段检查过。
async fn bind_dashboard(config: &ServerConfig) -> Result<Option<TcpListener>> {
    let Some(d) = &config.dashboard else {
        return Ok(None);
    };
    let addr: SocketAddr = d
        .addr
        .parse()
        .map_err(|e| Error::Config(format!("invalid dashboard addr: {e}")))?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| bind_error("dashboard listener", &d.addr, e))?;
    Ok(Some(listener))
}

/// HTTPS vhost 监听 + 证书（可选；启用时必须同时提供证书与私钥）。
async fn bind_vhost_https(config: &ServerConfig) -> Result<Option<(TcpListener, ServerTls)>> {
    let Some(port) = config.proxy.vhost_https_port else {
        return Ok(None);
    };
    let tls = load_vhost_tls(config)?
        .ok_or_else(|| Error::Other("vhost_https_port requires vhost TLS config".into()))?;
    let addr = format!("{}:{port}", config.server.bind_addr);
    let listener = TcpListener::bind((config.server.bind_addr.as_str(), port))
        .await
        .map_err(|e| bind_error("https vhost listener", &addr, e))?;
    Ok(Some((listener, tls)))
}

/// 加载 HTTPS vhost 证书与私钥；未启用 HTTPS vhost 时返回 `None`。
fn load_vhost_tls(config: &ServerConfig) -> Result<Option<ServerTls>> {
    if config.proxy.vhost_https_port.is_none() {
        return Ok(None);
    }
    let missing =
        || Error::Config("vhost_https_port requires vhost_tls_cert and vhost_tls_key".into());
    let cert = config.proxy.vhost_tls_cert.as_deref().ok_or_else(missing)?;
    let key = config.proxy.vhost_tls_key.as_deref().ok_or_else(missing)?;
    Ok(Some(ServerTls::new(
        std::path::Path::new(cert),
        std::path::Path::new(key),
    )?))
}

/// 仅校验 TLS 证书/私钥可解析，不绑定任何端口。
///
/// `Server::new` 会先绑定端口再加载 TLS；`--check` 与 exit 预检不能绑端口，
/// 因此用该函数提前发现证书损坏/不匹配，避免进程退出后才发现配置不可用。
pub fn validate_tls_config(config: &ServerConfig) -> Result<()> {
    load_control_tls(config)?;
    load_vhost_tls(config)?;
    Ok(())
}

/// 控制链路 / 工作连接共用的 TLS acceptor（可选）。
fn load_control_tls(config: &ServerConfig) -> Result<Option<ServerTls>> {
    if !(config.server.tls_enable || config.server.work_conn_tls) {
        return Ok(None);
    }
    if config.server.work_conn_tls
        && !config.server.tls_enable
        && !config.server.allow_plaintext_control
    {
        return Err(Error::Config(
            "work_conn_tls=true with tls_enable=false sends tokens over plaintext; \
             set tls_enable=true, or set allow_plaintext_control=true to explicitly accept the risk"
                .into(),
        ));
    }
    let missing = |field: &str| {
        Error::Config(format!(
            "{field} is required when tls_enable or work_conn_tls is set"
        ))
    };
    let cert = config
        .server
        .tls_cert
        .as_deref()
        .ok_or_else(|| missing("tls_cert"))?;
    let key = config
        .server
        .tls_key
        .as_deref()
        .ok_or_else(|| missing("tls_key"))?;
    Ok(Some(ServerTls::new(
        std::path::Path::new(cert),
        std::path::Path::new(key),
    )?))
}

/// 读取首帧，按类型分派到控制连接或工作连接处理。
///
/// 同一 `bind_port` 上可能混有 TLS 与明文连接（取决于 `tls_enable` / `work_conn_tls`），
/// 因此先 peek 首字节：TLS 握手记录以 `0x16` 开头，普通 rfrp 帧以协议版本 `0x01` 开头。
async fn handle_connection(
    stream: TcpStream,
    state: Arc<ServerState>,
    config: Arc<ServerConfig>,
    tls: Option<ServerTls>,
    first_frame_timeout: Duration,
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
) -> Result<()> {
    let peer_ip = stream
        .peer_addr()
        .map(|a| a.ip())
        .unwrap_or(std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
    // 首帧握手阶段（peek/TLS/首帧读取）尚未认证，单独限流：
    // 防止大量半开连接在该阶段长时间占用任务/套接字。
    let handshake_guard = match state.begin_handshake(peer_ip) {
        Some(g) => g,
        None => {
            tracing::debug!(%peer_ip, "too many pending handshakes; closing");
            return Ok(());
        }
    };
    // peek 也必须有超时：连接后不发任何字节的对端（端口扫描、半开连接）会
    // 永久挂住一个任务与套接字；10s 内无首字节直接关闭。
    let mut first = [0u8; 1];
    let n = match tokio::time::timeout(first_frame_timeout, stream.peek(&mut first)).await {
        Ok(r) => r?,
        Err(_) => {
            tracing::debug!("connection sent no first byte within timeout; closing");
            return Ok(());
        }
    };
    if n == 0 {
        return Ok(());
    }
    let looks_like_tls = first[0] == 0x16;

    let maybe_tls = if let Some(tls) = tls {
        if looks_like_tls {
            // 半截 TLS 握手（发送 ClientHello 后停住）不得长期占用任务与套接字。
            match tokio::time::timeout(
                Duration::from_secs(TLS_HANDSHAKE_TIMEOUT),
                tls.accept(stream),
            )
            .await
            {
                Ok(r) => MaybeTls::Tls(Box::new(r?)),
                Err(_) => {
                    tracing::debug!("TLS handshake timeout; closing");
                    return Ok(());
                }
            }
        } else {
            MaybeTls::Plain(stream)
        }
    } else {
        MaybeTls::Plain(stream)
    };
    let is_tls = matches!(&maybe_tls, MaybeTls::Tls(_));

    let (frame, stream) = match maybe_tls {
        MaybeTls::Plain(s) => {
            let (f, s) = tokio::time::timeout(first_frame_timeout, read_one_frame(s))
                .await
                .map_err(|_| rfrp_common::Error::Other("first frame timeout".into()))??;
            (f, Box::new(s) as BoxedStream)
        }
        MaybeTls::Tls(s) => {
            let (f, s) = tokio::time::timeout(first_frame_timeout, read_one_frame(*s))
                .await
                .map_err(|_| rfrp_common::Error::Other("first frame timeout".into()))??;
            (f, Box::new(s) as BoxedStream)
        }
    };

    // 首帧已读完：后续是认证/长连接阶段，不再占用握手许可。
    drop(handshake_guard);

    match frame.msg_type {
        MSG_LOGIN => {
            if config.server.tls_enable && !is_tls {
                tracing::warn!("plaintext login rejected: tls_enable=true");
                // 给明文客户端一个明确的可诊断错误，避免它只看到 EOF 后无限退避重连。
                control::reject_login(stream, Some("tls required")).await?;
                return Ok(());
            }
            if !config.server.tls_enable && is_tls {
                tracing::warn!("TLS login rejected: tls_enable=false");
                return Ok(());
            }
            control::handle_control_login(
                frame,
                stream,
                peer_ip,
                state,
                (*config).clone(),
                heartbeat_interval,
                heartbeat_timeout,
            )
            .await
        }
        MSG_START_WORK_CONN => {
            if config.server.work_conn_tls && !is_tls {
                tracing::warn!("plaintext work connection rejected: work_conn_tls=true");
                return Ok(());
            }
            work::handle_work_connection(frame, stream, state).await
        }
        other => {
            // 非 rfrp 客户端（扫描器/误连）会产生这种首帧，降为 debug。
            tracing::debug!("unexpected first frame msg_type={other:#x}, closing");
            Ok(())
        }
    }
}

/// 服务端 accept 后可能是明文 TCP 或 TLS 流。
enum MaybeTls {
    Plain(TcpStream),
    Tls(Box<ServerTlsStream<TcpStream>>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn silent_connection_is_dropped_by_peek_timeout() {
        // 连接后不发任何字节的对端（端口扫描/半开连接）不得永久挂住任务与套接字。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap(); // 只连接，不发数据
        let (server, _) = listener.accept().await.unwrap();

        let state = ServerState::new();
        let cfg = Arc::new(ServerConfig::default());
        let started = std::time::Instant::now();
        let res = handle_connection(
            server,
            state,
            cfg,
            None,
            Duration::from_millis(150), // 测试用短超时
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok(), "silent connection should be closed cleanly");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "must not hang: {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn closed_connection_before_first_byte_is_clean() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        drop(client);
        let res = handle_connection(
            server,
            ServerState::new(),
            Arc::new(ServerConfig::default()),
            None,
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok(), "EOF before first byte must be a clean close");
    }

    #[tokio::test]
    async fn unexpected_first_frame_is_closed_cleanly() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        // 合法版本 + 未知消息类型：应被识别为“非 rfrp 客户端”并安静关闭。
        let mut bytes = vec![rfrp_common::constants::PROTOCOL_VERSION, 0x7f];
        bytes.extend_from_slice(&0u32.to_be_bytes());
        client.write_all(&bytes).await.unwrap();

        let res = handle_connection(
            server,
            ServerState::new(),
            Arc::new(ServerConfig::default()),
            None,
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn plaintext_work_connection_rejected_when_tls_required() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let frame = rfrp_common::protocol::msg::Message::StartWorkConn(
            rfrp_common::protocol::msg::StartWorkConn {
                proxy_name: "web".into(),
                work_id: 1,
                work_conn_token: None,
                compression_level: None,
            },
        )
        .to_frame()
        .unwrap();
        let mut bytes = vec![frame.version, frame.msg_type];
        bytes.extend_from_slice(&(frame.payload.len() as u32).to_be_bytes());
        bytes.extend_from_slice(&frame.payload);
        client.write_all(&bytes).await.unwrap();

        let mut cfg = ServerConfig::default();
        cfg.server.tls_enable = false;
        cfg.server.work_conn_tls = true;
        let res = handle_connection(
            server,
            ServerState::new(),
            Arc::new(cfg),
            None,
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn handshake_limit_rejects_before_reading_frame() {
        let state = ServerState::new();
        let guards: Vec<_> = (0..rfrp_common::constants::MAX_UNAUTHENTICATED_CONNECTIONS)
            .map(|i| {
                let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::from(i as u32 + 1));
                state.begin_handshake(ip).expect("under limit")
            })
            .collect();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();

        let res = handle_connection(
            server,
            state.clone(),
            Arc::new(ServerConfig::default()),
            None,
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
        )
        .await;
        assert!(res.is_ok(), "over-limit handshake must be dropped cleanly");
        drop(guards);
    }

    #[test]
    fn classifies_expected_peer_errors() {
        use std::io::ErrorKind;
        assert!(is_expected_peer_error(&Error::Io(std::io::Error::new(
            ErrorKind::ConnectionReset,
            "reset"
        ))));
        assert!(is_expected_peer_error(&Error::Protocol("bad frame".into())));
        assert!(!is_expected_peer_error(&Error::Config("bad config".into())));
    }
}
