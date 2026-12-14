//! 客户端控制连接单元测试。

use super::*;
use rfrp_common::protocol::msg::{Close, Heartbeat, LoginResp, Message, NewProxyResp, ReqWorkConn};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{duplex, AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

/// 测试用心跳参数：足够长，避免干扰既有用例。
const TEST_HB_INTERVAL: Duration = Duration::from_secs(3600);
const TEST_HB_TIMEOUT: Duration = Duration::from_secs(3600);

async fn send_msg<W: AsyncWrite + Unpin>(w: &mut FramedWrite<W, FrameCodec>, m: Message) {
    w.send(m.to_frame().unwrap()).await.unwrap();
}

async fn recv_msg<R: AsyncRead + Unpin>(r: &mut FramedRead<R, FrameCodec>) -> Message {
    Message::from_frame(&r.next().await.unwrap().unwrap()).unwrap()
}

fn client_state_with_resp(name: &str) -> (Arc<ClientState>, oneshot::Receiver<NewProxyResp>) {
    let state = crate::client::test_state(
        "127.0.0.1:7000".parse::<SocketAddr>().unwrap(),
        "",
        HashMap::new(),
        false,
    );
    let (otx, orx) = oneshot::channel();
    state.resps.lock().insert(name.into(), otx);
    (state, orx)
}

fn default_state() -> Arc<ClientState> {
    crate::client::test_state(
        "127.0.0.1:7000".parse::<SocketAddr>().unwrap(),
        "",
        HashMap::new(),
        false,
    )
}

#[test]
fn inflight_work_requests_are_deduplicated() {
    let state = default_state();
    assert!(claim_inflight(&state, "web", 1));
    assert!(
        !claim_inflight(&state, "web", 1),
        "same (proxy, work_id) must be ignored while in flight"
    );
    assert!(claim_inflight(&state, "web", 2));

    // work_id=0 是池补充，允许多次。
    assert!(claim_inflight(&state, "web", 0));
    assert!(claim_inflight(&state, "web", 0));

    release_inflight(&state, "web", 1);
    assert!(
        claim_inflight(&state, "web", 1),
        "after the first task finishes, a retry must be allowed"
    );
}

#[tokio::test]
async fn dead_write_side_triggers_heartbeat_disconnect() {
    // 回归：写侧已死但读侧静默时，心跳看门狗必须判定连接失效并结束控制循环，让上层重连。
    // 旧实现发送失败后 `continue` 跳过本轮，客户端会永久卡住、不重连。
    // 注意保留 `_tx`（不发送、不 drop），否则 rx 关闭会走其它分支，测不到心跳路径。
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let task = tokio::spawn(control_loop(
        rfrp_common::testutil::DeadWriteStream,
        rx,
        default_state(),
        ClientConfig::default(),
        CancellationToken::new(),
        Duration::from_millis(30), // interval
        Duration::from_millis(60), // timeout
    ));

    let res = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(
        res.is_ok(),
        "control loop must end when the write path is dead"
    );
    res.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn newproxy_resp_routed_to_oneshot() {
    let (client_end, server_end) = duplex(8192);
    let (state, orx) = client_state_with_resp("ssh");
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        state,
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);

    assert!(matches!(recv_msg(&mut sr).await, Message::Login(_)));
    send_msg(
        &mut sw,
        Message::NewProxyResp(NewProxyResp {
            proxy_name: "ssh".into(),
            ok: true,
            error: None,
        }),
    )
    .await;
    let resp = tokio::time::timeout(Duration::from_secs(2), orx)
        .await
        .unwrap()
        .unwrap();
    assert!(resp.ok);
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_responds() {
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
    send_msg(&mut sw, Message::Heartbeat(Heartbeat { ts: 7 })).await;
    match recv_msg(&mut sr).await {
        Message::HeartbeatResp(h) => assert_eq!(h.ts, 7),
        other => panic!("expected HeartbeatResp, got {other:?}"),
    }
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn reqworkconn_keeps_loop_alive() {
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
    send_msg(
        &mut sw,
        Message::ReqWorkConn(ReqWorkConn {
            proxy_name: "ssh".into(),
            work_id: 1,
        }),
    )
    .await;
    send_msg(&mut sw, Message::Heartbeat(Heartbeat { ts: 9 })).await;
    match recv_msg(&mut sr).await {
        Message::HeartbeatResp(h) => assert_eq!(h.ts, 9),
        other => panic!("expected HeartbeatResp, got {other:?}"),
    }
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn future_heartbeat_resp_does_not_suppress_timeout() {
    // 客户端侧同理：超前的 HeartbeatResp 不得推进 pong_ts。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        ClientConfig::default(),
        CancellationToken::new(),
        Duration::from_millis(30),
        Duration::from_millis(80),
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
    let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut sr))
        .await
        .expect("heartbeat");
    if let Message::Heartbeat(h) = hb {
        send_msg(
            &mut sw,
            Message::HeartbeatResp(HeartbeatResp {
                ts: h.ts.saturating_add(10_000),
            }),
        )
        .await;
    }

    let res = tokio::time::timeout(Duration::from_secs(3), task).await;
    assert!(
        res.is_ok(),
        "future heartbeat resp must not suppress the client timeout"
    );
    res.unwrap().unwrap().unwrap();
}

#[tokio::test]
async fn close_exits() {
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn control_loop_exits_on_shutdown() {
    // 退出令牌被取消时，控制循环应立即退出（§14.4）。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        config,
        shutdown.clone(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));
    // 未取消前应持续存活。
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!task.is_finished());
    shutdown.cancel();
    // 优雅退出应发送 Close 帧（DESIGN §6.2.2）。
    let (sr, _sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    // 先消费 Login 帧，再取消并读取 Close 帧。
    let _ = recv_msg(&mut sr).await;
    let msg = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut sr))
        .await
        .expect("client should send Close before shutdown");
    assert!(matches!(msg, Message::Close(_)));
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn login_resp_routed_to_state() {
    // 校验 LoginResp 被路由到 state.login_tx，供 run() 区分致命/可恢复失败（§8.1）。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let state = crate::client::test_state(
        "127.0.0.1:7000".parse::<SocketAddr>().unwrap(),
        "rid",
        HashMap::new(),
        false,
    );
    let (lotx, lorx) = oneshot::channel();
    state.login_tx.lock().replace(lotx);

    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        state,
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // 客户端发出的 Login
    send_msg(
        &mut sw,
        Message::LoginResp(LoginResp {
            ok: false,
            error: Some("auth failed".into()),
            session_id: None,
            work_conn_tls: None,
            work_conn_token: None,
            protocol_version: None,
            compression_max: None,
        }),
    )
    .await;

    let resp = tokio::time::timeout(Duration::from_secs(2), lorx)
        .await
        .unwrap()
        .unwrap();
    assert!(!resp.ok);
    assert_eq!(resp.error.as_deref(), Some("auth failed"));
    task.abort();
}

#[tokio::test]
async fn newproxy_resp_err_routed_to_oneshot() {
    // NewProxyResp{ok=false} 也应路由到注册时的 oneshot（§8.1 失败路径）。
    let (client_end, server_end) = duplex(8192);
    let (state, orx) = client_state_with_resp("ssh");
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        state,
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));
    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    assert!(matches!(recv_msg(&mut sr).await, Message::Login(_)));
    send_msg(
        &mut sw,
        Message::NewProxyResp(NewProxyResp {
            proxy_name: "ssh".into(),
            ok: false,
            error: Some("port occupied".into()),
        }),
    )
    .await;
    let resp = tokio::time::timeout(Duration::from_secs(2), orx)
        .await
        .unwrap()
        .unwrap();
    assert!(!resp.ok);
    assert_eq!(resp.error.as_deref(), Some("port occupied"));
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn unknown_control_msg_ignored_keeps_loop_alive() {
    // 客户端收到不认识的 StartWorkConn 等控制消息应忽略并保持循环存活。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let config = ClientConfig::default();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        config,
        CancellationToken::new(),
        TEST_HB_INTERVAL,
        TEST_HB_TIMEOUT,
    ));
    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
    send_msg(
        &mut sw,
        Message::StartWorkConn(StartWorkConn {
            proxy_name: "p".into(),
            work_id: 7,
            work_conn_token: None,
            compression_level: None,
        }),
    )
    .await;
    // 随后 Heartbeat 仍应得到回应，证明循环未退出。
    send_msg(&mut sw, Message::Heartbeat(Heartbeat { ts: 3 })).await;
    match recv_msg(&mut sr).await {
        Message::HeartbeatResp(h) => assert_eq!(h.ts, 3),
        other => panic!("expected HeartbeatResp, got {other:?}"),
    }
    send_msg(&mut sw, Message::Close(Close { reason: None })).await;
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn heartbeat_timeout_detects_dead_connection() {
    // 半开连接（对端不回 HeartbeatResp）必须被心跳看门狗检测并退出控制循环，
    // 否则客户端会永久卡住、无法重连（reader 不会返回）。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        ClientConfig::default(),
        CancellationToken::new(),
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));

    let (sr, _sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    // 消费 Login；随后应收到 Heartbeat，但故意不回应。
    let _ = recv_msg(&mut sr).await;
    let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut sr))
        .await
        .expect("client should send heartbeat");
    assert!(matches!(hb, Message::Heartbeat(_)));

    // 看门狗超时后控制循环应自行退出（供上层重连）。
    let res = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("control loop must exit on heartbeat timeout");
    assert!(res.is_ok());
}

#[tokio::test]
async fn heartbeat_keeps_alive_when_peer_responds() {
    // 对端正常回应心跳时，控制循环应持续存活（不误判断连）。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        default_state(),
        ClientConfig::default(),
        CancellationToken::new(),
        Duration::from_millis(50),
        Duration::from_millis(100),
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login
                                     // 连续回应若干轮心跳。
    for _ in 0..3 {
        let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut sr))
            .await
            .expect("heartbeat");
        if let Message::Heartbeat(h) = hb {
            send_msg(&mut sw, Message::HeartbeatResp(HeartbeatResp { ts: h.ts })).await;
        }
    }
    assert!(!task.is_finished(), "control loop must stay alive");
    task.abort();
}

#[tokio::test]
async fn heartbeat_resp_updates_rtt_metric() {
    // 客户端同样用 HeartbeatResp.ts 计算控制链路 RTT（rfrp_client_rtt_ms）。
    let (client_end, server_end) = duplex(8192);
    let (_tx, rx) = mpsc::channel::<Message>(64);
    let state = default_state();
    let task = tokio::spawn(control_loop(
        client_end,
        rx,
        state.clone(),
        ClientConfig::default(),
        CancellationToken::new(),
        Duration::from_millis(20),
        Duration::from_millis(200),
    ));

    let (sr, sw) = split(server_end);
    let mut sr = FramedRead::new(sr, FrameCodec);
    let mut sw = FramedWrite::new(sw, FrameCodec);
    let _ = recv_msg(&mut sr).await; // Login

    let hb = tokio::time::timeout(Duration::from_secs(2), recv_msg(&mut sr))
        .await
        .expect("heartbeat");
    if let Message::Heartbeat(h) = hb {
        send_msg(
            &mut sw,
            Message::HeartbeatResp(HeartbeatResp {
                ts: h.ts.saturating_sub(50),
            }),
        )
        .await;
    }

    let mut seen = 0;
    for _ in 0..50 {
        seen = state.metrics.rtt_ms();
        if seen >= 50 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(seen >= 50, "rtt_ms should be >= 50, got {seen}");
    task.abort();
}
