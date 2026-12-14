//! 服务端控制连接单元测试。

use super::*;
use rfrp_common::constants::PROTOCOL_VERSION;
use std::time::Duration;
use tokio::io::duplex;

async fn send_msg<W: tokio::io::AsyncWrite + Unpin>(
    w: &mut FramedWrite<W, FrameCodec>,
    m: Message,
) {
    w.send(m.to_frame().unwrap()).await.unwrap();
}

async fn recv_msg<R: tokio::io::AsyncRead + Unpin>(r: &mut FramedRead<R, FrameCodec>) -> Message {
    Message::from_frame(&r.next().await.unwrap().unwrap()).unwrap()
}

/// 由名字派生确定性 UUID：同名稳定，同时满足服务端 UUID 校验。
fn login_run_id(run_id: &str) -> String {
    let mut b = [0u8; 16];
    for (i, byte) in run_id.as_bytes().iter().take(16).enumerate() {
        b[i] = *byte;
    }
    uuid::Uuid::from_bytes(b).to_string()
}

const TEST_TOKEN: &str = "test-token";

fn login_frame(run_id: &str) -> Frame {
    Message::Login(Login {
        run_id: login_run_id(run_id),
        token: TEST_TOKEN.into(),
        version: PROTOCOL_VERSION,
    })
    .to_frame()
    .unwrap()
}

fn test_config() -> ServerConfig {
    let mut cfg = ServerConfig::default();
    cfg.server.token = TEST_TOKEN.into();
    cfg
}

#[tokio::test]
async fn cleanup_clears_proxy_domains() {
    let state = ServerState::new();
    let session = test_session("r");
    session
        .proxy_domains
        .lock()
        .insert("dev.example.com".into(), "web".into());
    session
        .proxies
        .lock()
        .insert("udp".into(), test_entry(ProxyType::Udp));
    let socket = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
    let udp_proxy = Arc::new(crate::udp::UdpProxy {
        socket,
        sessions: Mutex::new(HashMap::new()),
        pending_by_id: Mutex::new(HashMap::new()),
        pending_client: Mutex::new(HashMap::new()),
        metrics: Arc::new(crate::metrics::Metrics::new()),
        stats: Arc::new(crate::metrics::ProxyStats::default()),
        packet_pool: Arc::new(Mutex::new(Vec::new())),
        queue_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        global_queue_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        global_queue_max: rfrp_common::constants::UDP_GLOBAL_QUEUE_MAX_BYTES,
        global_sessions: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        global_sessions_max: rfrp_common::constants::MAX_TOTAL_UDP_SESSIONS,
        session_timeout: std::time::Duration::from_secs(60),
        pending_timeout: std::time::Duration::from_secs(10),
        owner_session_id: session.session_id.clone(),
        max_sessions: rfrp_common::constants::MAX_UDP_SESSIONS_PER_PROXY,
        stop: tokio_util::sync::CancellationToken::new(),
    });
    state.udp.lock().insert("udp".into(), udp_proxy.clone());
    state.sessions.lock().insert("r".into(), session.clone());

    cleanup(&session, &state);
    assert!(
        session.proxy_domains.lock().is_empty(),
        "cleanup must clear vhost domain mappings"
    );
    assert!(
        state.udp.lock().is_empty(),
        "cleanup must remove udp proxy registry"
    );
    assert!(
        udp_proxy.stop.is_cancelled(),
        "cleanup must cancel the udp stop token so in-flight work conns release the port"
    );
}

#[tokio::test]
async fn newproxy_heartbeat_close_flow() {
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();

    let task = tokio::spawn(handle_control_login(
        login_frame("r1"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));

    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);

    // 登录响应
    let resp = recv_msg(&mut cr).await;
    assert!(matches!(resp, Message::LoginResp(_)));
    // NewProxy -> NewProxyResp(ok)
    send_msg(
        &mut cw,
        Message::NewProxy(NewProxy {
            proxy_name: "ssh".into(),
            r#type: ProxyType::Tcp,
            remote_port: Some(6000),
            custom_domains: None,
        }),
    )
    .await;
    let np = recv_msg(&mut cr).await;
    match np {
        Message::NewProxyResp(r) => assert!(r.ok),
        _ => panic!("expected NewProxyResp, got {np:?}"),
    }
    // Heartbeat -> HeartbeatResp (echo ts)
    send_msg(&mut cw, Message::Heartbeat(Heartbeat { ts: 42 })).await;
    match recv_msg(&mut cr).await {
        Message::HeartbeatResp(h) => assert_eq!(h.ts, 42),
        _ => panic!("expected HeartbeatResp"),
    }
    // Close -> 控制循环结束
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_timeout_disconnects() {
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();

    // 极小间隔/超时；客户端不回应 Heartbeat，应触发超时断开。
    let task = tokio::spawn(handle_control_login(
        login_frame("r2"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_millis(30),
        Duration::from_millis(60),
    ));

    // 客户端读取 LoginResp 后保持连接空闲（不回应心跳）。
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let _ = recv_msg(&mut cr).await;

    // 控制任务应在数秒内因心跳超时而结束。
    let res = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(res.is_ok(), "control task must end on heartbeat timeout");
    res.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn future_heartbeat_ts_does_not_suppress_timeout() {
    // 回归：ts 超前于本端发送值的 HeartbeatResp 不得推进 pong_ts，否则可用
    // u64::MAX 让后续每轮心跳立即通过，永久绕过超时检测。
    let (server_end, client_end) = duplex(8192);
    let task = tokio::spawn(handle_control_login(
        login_frame("futureHb"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        ServerState::new(),
        test_config(),
        Duration::from_millis(30),
        Duration::from_millis(80),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    let _ = recv_msg(&mut cr).await; // LoginResp
    let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut cr))
        .await
        .expect("heartbeat");
    if let Message::Heartbeat(h) = hb {
        send_msg(
            &mut cw,
            Message::HeartbeatResp(HeartbeatResp {
                ts: h.ts.saturating_add(10_000),
            }),
        )
        .await;
    }

    let res = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(
        res.is_ok(),
        "future heartbeat ts must not suppress the timeout"
    );
    res.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_keeps_alive_when_client_responds() {
    // 客户端正常回应心跳时，服务端不应误判超时断开（§8.3 心跳修复）。
    // 此前“间隔(30s) > 超时(10s)”会导致首个心跳周期即误杀控制连接，
    // 进而触发重连去重、回收代理监听与在途工作连接。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("hbAlive"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_millis(30), // interval
        Duration::from_millis(60), // timeout
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    // 消费 LoginResp，并对每个 Heartbeat 回应 HeartbeatResp。
    let _ = recv_msg(&mut cr).await;
    let responder = tokio::spawn(async move {
        while let Message::Heartbeat(h) = recv_msg(&mut cr).await {
            send_msg(&mut cw, Message::HeartbeatResp(HeartbeatResp { ts: h.ts })).await;
        }
    });
    // 等待超过数个心跳周期，控制任务应仍存活（未被误杀）。
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !task.is_finished(),
        "control task must stay alive while client responds to heartbeats"
    );
    task.abort();
    responder.abort();
}

#[tokio::test]
async fn dead_write_side_triggers_heartbeat_disconnect() {
    // 回归：写侧已死（写任务退出 → 出站通道关闭）但读侧静默时，心跳看门狗必须判定断连。
    // 旧实现在发送失败后 `continue` 跳过本轮，导致永不判定超时；半开连接下 reader 也不会
    // 返回，服务端就会一直保留该会话（Dashboard 幽灵会话、端口不释放）。
    let state = ServerState::new();
    let task = tokio::spawn(handle_control_login(
        login_frame("deadWrite"),
        rfrp_common::testutil::DeadWriteStream,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        test_config(),
        Duration::from_millis(30), // interval
        Duration::from_millis(60), // timeout
    ));

    let res = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(
        res.is_ok(),
        "control task must end when the write path is dead"
    );
    res.unwrap().unwrap().unwrap();
    assert!(
        state.sessions.lock().is_empty(),
        "session must be removed from the registry"
    );
}

#[tokio::test]
async fn session_limit_rejects_new_login() {
    // 全局会话上限：达到上限后新 run_id 的登录被拒（防止用随机 run_id 无限建会话）。
    let state = ServerState::new();
    state
        .max_sessions
        .store(1, std::sync::atomic::Ordering::Relaxed);
    state
        .sessions
        .lock()
        .insert(login_run_id("existing"), test_session("existing"));

    let (server_end, client_end) = duplex(8192);
    let task = tokio::spawn(handle_control_login(
        login_frame("newcomer"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        test_config(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => assert!(!r.ok, "over-limit login must be rejected"),
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn session_limit_allows_same_run_id_reconnect() {
    // 同一 run_id 的重连替换不计新增：即使全局额度已满也应放行。
    let state = ServerState::new();
    state
        .max_sessions
        .store(1, std::sync::atomic::Ordering::Relaxed);
    state
        .sessions
        .lock()
        .insert(login_run_id("dup"), test_session("dup"));

    let (server_end, client_end) = duplex(8192);
    let task = tokio::spawn(handle_control_login(
        login_frame("dup"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        test_config(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => assert!(r.ok, "same-run_id reconnect must be allowed at the cap"),
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.abort();
}

#[tokio::test]
async fn per_ip_session_limit_rejects_new_login() {
    // 每来源 IP 上限：同一 IP 的新 run_id 被拒（全局额度仍有余量）。
    let state = ServerState::new();
    state
        .max_sessions_per_ip
        .store(1, std::sync::atomic::Ordering::Relaxed);
    state
        .sessions
        .lock()
        .insert(login_run_id("existing"), test_session("existing"));

    let (server_end, client_end) = duplex(8192);
    let task = tokio::spawn(handle_control_login(
        login_frame("newcomer"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        test_config(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => assert!(!r.ok, "per-ip over-limit login must be rejected"),
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn non_login_first_frame_errors() {
    let (server_end, _client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let bad = Message::Heartbeat(Heartbeat { ts: 1 }).to_frame().unwrap();
    let res = handle_control_login(
        bad,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    )
    .await;
    assert!(res.is_err());
}

#[tokio::test]
async fn reconnect_same_run_id_replaces_old_session() {
    let state = ServerState::new();
    let config = test_config();

    // 首个同名 run_id 会话登录。
    let (s1, c1) = duplex(8192);
    let t1 = tokio::spawn(handle_control_login(
        login_frame("rdup"),
        s1,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        config.clone(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr1, _cw1) = split(c1);
    let mut cr1 = FramedRead::new(cr1, FrameCodec);
    let _ = recv_msg(&mut cr1).await; // 消费 LoginResp，避免缓冲满

    // 同名 run_id 的第二个会话登录 -> 应触发旧会话去重清理（§8.3）。
    let (s2, c2) = duplex(8192);
    let t2 = tokio::spawn(handle_control_login(
        login_frame("rdup"),
        s2,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        config.clone(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr2, _cw2) = split(c2);
    let mut cr2 = FramedRead::new(cr2, FrameCodec);
    let resp2 = recv_msg(&mut cr2).await;
    assert!(
        matches!(resp2, Message::LoginResp(_)),
        "second login must succeed"
    );

    // 旧会话应被 stop 通知退出（去重清理）。
    let r = tokio::time::timeout(Duration::from_secs(3), t1).await;
    assert!(
        r.is_ok(),
        "old control loop must stop on reconnect with same run_id"
    );
    r.unwrap().unwrap().unwrap();

    // 新会话仍存活。
    assert!(!t2.is_finished());
    t2.abort();
}

#[tokio::test]
async fn login_version_mismatch_rejected() {
    // 协议版本不匹配：服务端回 LoginResp{ok=false, "version mismatch"} 并直接结束（§6.6）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let bad = Message::Login(Login {
        run_id: "x".into(),
        token: TEST_TOKEN.into(),
        version: PROTOCOL_VERSION + 1,
    })
    .to_frame()
    .unwrap();
    let task = tokio::spawn(handle_control_login(
        bad,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(!r.ok);
            let err = r.error.expect("version mismatch must be reported");
            assert!(
                err.starts_with("version mismatch"),
                "error must keep the stable prefix, got {err:?}"
            );
            // 错误详情应带出客户端声明版本与服务端支持列表（便于直接排障）。
            assert!(err.contains("client=3"), "{err}");
            assert!(err.contains("server supports"), "{err}");
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    // 控制任务应直接结束（未建立会话）。
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn login_echoes_negotiated_protocol_version() {
    // 协商成功后，服务端在 LoginResp 里回传本次会话使用的协议版本（DESIGN §6.4），
    // 客户端据此确认双方语义一致。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rVer"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(r.ok);
            assert_eq!(
                r.protocol_version,
                Some(PROTOCOL_VERSION),
                "server must echo the negotiated protocol version"
            );
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.abort();
}

#[tokio::test]
async fn auth_failure_rejects_without_echo() {
    // token 错误时返回 LoginResp{ok=false, error=None}，不建立会话（DESIGN §10.2）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let mut config = test_config();
    config.server.token = "secret".into();

    let bad = Message::Login(Login {
        run_id: "rAuth".into(),
        token: "wrong".into(),
        version: PROTOCOL_VERSION,
    })
    .to_frame()
    .unwrap();
    let task = tokio::spawn(handle_control_login(
        bad,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(!r.ok);
            assert!(r.error.is_none(), "auth failure must not echo reason");
            assert!(r.session_id.is_none());
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.await.unwrap().unwrap();
    assert!(state.sessions.lock().is_empty());
}

#[tokio::test]
async fn control_loop_exits_on_shutdown() {
    // 退出令牌被取消时，控制循环应立即退出（§14.4）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let shutdown = state.shutdown.clone();
    let task = tokio::spawn(handle_control_login(
        login_frame("rsd"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    // 消费 LoginResp，确认已登录且未退出。
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let _ = recv_msg(&mut cr).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!task.is_finished());
    shutdown.cancel();
    // 服务端退出应发送 Close 帧（DESIGN §6.2.2）。
    let msg = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut cr))
        .await
        .expect("server should send Close before shutdown");
    assert!(matches!(msg, Message::Close(_)));
    let r = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(r.is_ok(), "control loop must exit on shutdown token");
    r.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn login_ok_returns_session_id_and_registers() {
    // 正常登录：LoginResp{ok=true, session_id=Some}，且会话写入 registry（§8.1）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rOk"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(r.ok);
            assert!(r.session_id.is_some());
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    assert_eq!(state.sessions.lock().len(), 1);
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn login_resp_advertises_server_compression_max() {
    // 服务端上限由状态携带：默认 high，测试注入 low 后 LoginResp 必须如实下发。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    state.compression_max.store(1, Ordering::Relaxed);
    let task = tokio::spawn(handle_control_login(
        login_frame("rCompression"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        test_config(),
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(r.ok);
            assert_eq!(r.compression_max, Some(1));
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn newproxy_rejection_routed_to_resp() {
    // NewProxy 被拒（端口不在允许范围）应经控制循环回 NewProxyResp{ok=false}（§8.1）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let mut config = test_config();
    config.proxy.allow_ports = "5000-5001".into();
    let task = tokio::spawn(handle_control_login(
        login_frame("rRej"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));
    send_msg(
        &mut cw,
        Message::NewProxy(NewProxy {
            proxy_name: "p".into(),
            r#type: ProxyType::Tcp,
            remote_port: Some(18080),
            custom_domains: None,
        }),
    )
    .await;
    match recv_msg(&mut cr).await {
        Message::NewProxyResp(r) => {
            assert_eq!(r.proxy_name, "p");
            assert!(!r.ok);
            assert!(r.error.is_some());
        }
        other => panic!("expected NewProxyResp, got {other:?}"),
    }
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn unknown_control_msg_ignored_keeps_loop_alive() {
    // 控制循环不处理 StartWorkConn：忽略后循环仍存活（§8.2 控制/工作连接分离）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rIgn"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));
    send_msg(
        &mut cw,
        Message::StartWorkConn(StartWorkConn {
            proxy_name: "p".into(),
            work_id: 5,
            work_conn_token: None,
            compression_level: None,
        }),
    )
    .await;
    // 随后 Heartbeat 仍应得到 HeartbeatResp，证明循环未退出。
    send_msg(&mut cw, Message::Heartbeat(Heartbeat { ts: 1 })).await;
    match recv_msg(&mut cr).await {
        Message::HeartbeatResp(h) => assert_eq!(h.ts, 1),
        other => panic!("expected HeartbeatResp, got {other:?}"),
    }
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn malformed_frame_breaks_control_loop() {
    // 版本不符的帧导致解码错误：控制循环应断开（Ok 返回，§6.1）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rBad"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));
    cw.send(Frame::new(
        PROTOCOL_VERSION.wrapping_add(1),
        MSG_HEARTBEAT,
        b"{}".to_vec(),
    ))
    .await
    .unwrap();
    let r = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(r.is_ok(), "control loop must break on malformed frame");
    r.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn eof_closes_control_loop() {
    // 客户端两端关闭 -> 服务端读到 EOF -> 控制循环断开（Ok 返回）。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rEof"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));
    // 关闭客户端两端（模拟断开）-> 服务端读到 EOF -> 控制循环断开。
    drop(cr);
    drop(cw);
    let r = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(r.is_ok(), "control loop must break on EOF");
    r.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn teardown_after_peer_eof_is_prompt() {
    // 回归：客户端断开后，控制任务必须**立即**结束（远快于写任务的 1 秒硬超时）。
    //
    // 旧实现：`Session` 结构里持有一份 `tx` 克隆，`drop(tx)` 并不会关闭通道，
    // 写任务的 `rx.recv()` 永远挂起 -> 只能等 1 秒超时被 abort。
    // 这 1 秒里会话资源（公网端口、代理监听、预热池）都还占着。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let task = tokio::spawn(handle_control_login(
        login_frame("rPrompt"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));

    // 客户端断开 -> 服务端读到 EOF。
    drop(cr);
    drop(cw);

    let started = std::time::Instant::now();
    let r = tokio::time::timeout(Duration::from_millis(500), task).await;
    assert!(
        r.is_ok(),
        "control task must end promptly after peer EOF (regression: 1s writer timeout)"
    );
    r.unwrap().unwrap().unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "teardown took {:?}, must be well below the 1s writer timeout",
        started.elapsed()
    );
    assert!(
        state.sessions.lock().is_empty(),
        "session must be unregistered immediately after disconnect"
    );
}

#[tokio::test]
async fn login_invalid_run_id_rejected() {
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let bad = Message::Login(Login {
        run_id: "not-a-uuid".into(),
        token: TEST_TOKEN.into(),
        version: PROTOCOL_VERSION,
    })
    .to_frame()
    .unwrap();
    let task = tokio::spawn(handle_control_login(
        bad,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(!r.ok);
            assert!(r.error.is_none());
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn login_oversize_token_rejected() {
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let bad = Message::Login(Login {
        run_id: uuid::Uuid::new_v4().to_string(),
        token: "x".repeat(MAX_TOKEN_LEN + 1),
        version: PROTOCOL_VERSION,
    })
    .to_frame()
    .unwrap();
    let task = tokio::spawn(handle_control_login(
        bad,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => assert!(!r.ok),
        other => panic!("expected LoginResp, got {other:?}"),
    }
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn newproxy_invalid_name_rejected() {
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let config = test_config();
    let login = Message::Login(Login {
        run_id: uuid::Uuid::new_v4().to_string(),
        token: TEST_TOKEN.into(),
        version: PROTOCOL_VERSION,
    })
    .to_frame()
    .unwrap();
    let task = tokio::spawn(handle_control_login(
        login,
        server_end,
        "127.0.0.1".parse().unwrap(),
        state,
        config,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    assert!(matches!(recv_msg(&mut cr).await, Message::LoginResp(_)));
    send_msg(
        &mut cw,
        Message::NewProxy(NewProxy {
            proxy_name: "bad/name".into(),
            r#type: ProxyType::Tcp,
            remote_port: Some(6000),
            custom_domains: None,
        }),
    )
    .await;
    match recv_msg(&mut cr).await {
        Message::NewProxyResp(r) => {
            assert!(!r.ok);
            assert_eq!(r.error.as_deref(), Some("invalid field"));
        }
        other => panic!("expected NewProxyResp, got {other:?}"),
    }
    send_msg(&mut cw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_resp_updates_rtt_metric() {
    // HeartbeatResp 回传的 ts 用于计算控制链路 RTT，并写入 rfrp_rtt_ms 指标。
    let (server_end, client_end) = duplex(8192);
    let state = ServerState::new();
    let task = tokio::spawn(handle_control_login(
        login_frame("rttMetric"),
        server_end,
        "127.0.0.1".parse().unwrap(),
        state.clone(),
        test_config(),
        Duration::from_millis(20),  // interval
        Duration::from_millis(200), // timeout
    ));
    let (cr, cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    let mut cw = FramedWrite::new(cw, FrameCodec);
    let _ = recv_msg(&mut cr).await; // LoginResp

    // 等一个 Heartbeat，用「回退 50ms 的 ts」回应，使 RTT 可确定断言。
    let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut cr))
        .await
        .expect("heartbeat");
    if let Message::Heartbeat(h) = hb {
        send_msg(
            &mut cw,
            Message::HeartbeatResp(HeartbeatResp {
                ts: h.ts.saturating_sub(50),
            }),
        )
        .await;
    }

    let mut seen = 0;
    for _ in 0..50 {
        seen = state.rtt_ms();
        if seen >= 50 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(seen >= 50, "rtt_ms should be >= 50, got {seen}");
    task.abort();
}

#[tokio::test]
async fn rtt_is_tracked_per_session() {
    // RTT 逐会话维护：全局 `rfrp_rtt_ms` 取各会话最大值（最差链路），
    // 而不是一个被“最后回包会话”覆盖的单值。
    let state = ServerState::new();
    let s1 = test_session("rtt1");
    let s2 = test_session("rtt2");
    state.sessions.lock().insert("rtt1".into(), s1.clone());
    state.sessions.lock().insert("rtt2".into(), s2.clone());

    // 无会话时为 0（= 未测得）。
    assert_eq!(state.rtt_ms(), 0);

    s1.rtt_ms.store(30, std::sync::atomic::Ordering::Relaxed);
    s2.rtt_ms.store(90, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(state.rtt_ms(), 90, "global rtt must be the worst session");

    // 最差会话断开后，聚合值应回落到剩余会话。
    state.sessions.lock().remove("rtt2");
    assert_eq!(state.rtt_ms(), 30);
}

#[tokio::test]
async fn login_rate_limited_after_repeated_failures() {
    use std::net::IpAddr;

    use rfrp_common::config::ServerSection;
    use rfrp_common::constants::LOGIN_FAILURE_LIMIT;

    let ip: IpAddr = "203.0.113.9".parse().unwrap();
    let state = ServerState::new();
    let cfg = ServerConfig {
        server: ServerSection {
            token: "right-token".into(),
            ..Default::default()
        },
        ..Default::default()
    };

    // 连续失败达到上限。
    for _ in 0..LOGIN_FAILURE_LIMIT {
        let (server_end, _client_end) = duplex(8192);
        let task = tokio::spawn(handle_control_login(
            login_frame("rl"),
            server_end,
            ip,
            state.clone(),
            cfg.clone(),
            Duration::from_secs(30),
            Duration::from_secs(10),
        ));
        let _ = task.await;
    }

    // 达到上限后：即使携带正确 token 也应被限速拒绝，并返回可重试错误。
    let mut login = Message::from_frame(&login_frame("rl")).unwrap();
    if let Message::Login(l) = &mut login {
        l.token = "right-token".into();
    }
    let (server_end, client_end) = duplex(8192);
    let task = tokio::spawn(handle_control_login(
        login.to_frame().unwrap(),
        server_end,
        ip,
        state.clone(),
        cfg,
        Duration::from_secs(30),
        Duration::from_secs(10),
    ));
    let (cr, _cw) = split(client_end);
    let mut cr = FramedRead::new(cr, FrameCodec);
    match recv_msg(&mut cr).await {
        Message::LoginResp(r) => {
            assert!(!r.ok, "rate-limited login must be rejected");
            assert_eq!(
                r.error.as_deref(),
                Some("rate limited"),
                "rate limit must be a retryable error, not a fatal auth failure"
            );
        }
        other => panic!("expected LoginResp, got {other:?}"),
    }
    let _ = task.await;

    // 其他 IP 不受影响。
    assert!(state.login_allowed("203.0.113.10".parse().unwrap()));
}
