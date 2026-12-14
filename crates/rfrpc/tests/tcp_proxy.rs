//! TCP 全链路集成测试（DESIGN §14.2）。

mod common;

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use rfrp_common::config::{ClientProxy, CompressionLevel};
use rfrp_common::protocol::msg::ProxyType;
use rfrps::server::Server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn tcp_proxy_compression_levels_roundtrip() {
    for level in [
        CompressionLevel::Low,
        CompressionLevel::Medium,
        CompressionLevel::High,
    ] {
        let echo_port = spawn_echo().await;
        let (srv, addr) = start_server(server_config(0)).await;
        let remote = free_port();
        let mut proxy = tcp_proxy("compressed", echo_port, remote);
        proxy.compression = level;
        let cli = start_client(client_config(addr, vec![proxy], None)).await;
        assert!(
            wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
            "compressed proxy should become ready ({level:?})"
        );

        expect_echo(remote, addr, b"hello compression").await;
        let big = b"compressible payload ".repeat(8192);
        expect_echo(remote, addr, &big).await;

        srv.abort();
        cli.abort();
    }
}

#[tokio::test]
async fn tcp_proxy_roundtrip() {
    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("p1", echo_port, remote)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    // 小包
    expect_echo(remote, addr, b"hello world").await;

    // 大包（超过常见 MTU，验证分段桥接）
    let big = vec![0xABu8; 65536];
    expect_echo(remote, addr, &big).await;

    // 多轮往返
    let pkt = [0x5u8; 200];
    for _ in 0..5 {
        expect_echo(remote, addr, &pkt).await;
    }

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_concurrent_users() {
    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("p1", echo_port, remote)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    let n = 20u16;
    let mut handles = Vec::new();
    for i in 0..n {
        handles.push(tokio::spawn(async move {
            let data = format!("user-{i}").into_bytes();
            expect_echo(remote, addr, &data).await;
        }));
    }
    for h in handles {
        h.await.unwrap();
    }

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_multiple_proxies() {
    let echo1 = spawn_echo().await;
    let echo2 = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let r1 = free_port();
    let r2 = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("ssh", echo1, r1), tcp_proxy("web", echo2, r2)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, r1, Duration::from_secs(5)).await,
        "first proxy should become ready"
    );

    expect_echo(r1, addr, b"to-ssh").await;
    expect_echo(r2, addr, b"to-web").await;
    expect_echo(r2, addr, b"web-again").await;
    expect_echo(r1, addr, b"ssh-again").await;

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_prewarms_all_pool_slots() {
    // pool_size=3 必须实际建立 3 条到本地服务的预热连接，而不是只建立 1 条。
    init_logging();
    let local = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_port = local.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = local.accept().await {
            counter.fetch_add(1, Ordering::Relaxed);
            held.push(s);
        }
    });

    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let proxy = ClientProxy {
        name: "p-pool".into(),
        r#type: ProxyType::Tcp,
        local_ip: "127.0.0.1".into(),
        local_port,
        remote_port: Some(remote),
        custom_domains: None,
        pool_size: 3,
        compression: Default::default(),
    };
    let cli = start_client(client_config(addr, vec![proxy], None)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while accepted.load(Ordering::Relaxed) < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected 3 prewarmed local connections, got {}",
            accepted.load(Ordering::Relaxed)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_pool_size_two() {
    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let proxy = ClientProxy {
        name: "p1".into(),
        r#type: ProxyType::Tcp,
        local_ip: "127.0.0.1".into(),
        local_port: echo_port,
        remote_port: Some(remote),
        custom_domains: None,
        pool_size: 2,
        compression: Default::default(),
    };
    let cli = start_client(client_config(addr, vec![proxy], None)).await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    for i in 0..3 {
        expect_echo(remote, addr, format!("pool-{i}").as_bytes()).await;
    }

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_concurrent_same_proxy_keep_open() {
    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("p1", echo_port, remote)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    let n = 5u16;
    let mut users = Vec::new();
    for i in 0..n {
        let mut u = TcpStream::connect((addr.ip(), remote))
            .await
            .expect("connect to server remote_port");
        u.write_all(format!("u{i}").as_bytes()).await.unwrap();
        users.push(u);
    }
    let verify = async {
        for (i, u) in users.iter_mut().enumerate() {
            let mut buf = vec![0u8; format!("u{i}").len()];
            u.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, format!("u{i}").as_bytes());
        }
    };
    tokio::time::timeout(Duration::from_secs(10), verify)
        .await
        .expect("all concurrent connections should be served");

    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_rejects_unregistered_port() {
    let (srv, addr) = start_server(server_config(0)).await;
    let unregistered = free_port();
    match TcpStream::connect((addr.ip(), unregistered)).await {
        Ok(mut user) => {
            let mut buf = [0u8; 1];
            let n = user.read(&mut buf).await.unwrap();
            assert_eq!(n, 0, "unregistered port should close immediately");
        }
        Err(_) => { /* 端口无人监听，连接失败同样说明无代理 */ }
    }
    srv.abort();
}

#[tokio::test]
async fn first_user_connection_receives_pushed_data_from_local() {
    // 模拟 SSH：本地服务在 accept 后立即推送 banner，再回显。
    // 验证预热池连接在第一次被用户使用时能正确透传已推送的数据。
    let local = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_port = local.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = local.accept().await {
            tokio::spawn(async move {
                let _ = s.write_all(b"BANNER\n").await;
                let (mut r, mut w) = tokio::io::split(s);
                let _ = tokio::io::copy(&mut r, &mut w).await;
            });
        }
    });

    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let proxy = ClientProxy {
        name: "ssh".into(),
        r#type: ProxyType::Tcp,
        local_ip: "127.0.0.1".into(),
        local_port,
        remote_port: Some(remote),
        custom_domains: None,
        pool_size: 1,
        compression: Default::default(),
    };
    let cli = start_client(client_config(addr, vec![proxy], None)).await;

    // 等待预热完成（不消费池内连接）。
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut user = TcpStream::connect((addr.ip(), remote)).await.unwrap();
    let mut buf = [0u8; 7];
    let r = tokio::time::timeout(Duration::from_secs(3), user.read_exact(&mut buf)).await;
    assert!(
        r.is_ok(),
        "first user connection must receive pushed banner"
    );
    assert_eq!(&buf, b"BANNER\n");

    drop(user);
    srv.abort();
    cli.abort();
}

#[tokio::test]
async fn tcp_proxy_connection_cap_enforced() {
    let echo_port = spawn_echo().await;
    let server = Server::new(server_config(0))
        .await
        .unwrap()
        .with_max_active(2);
    let addr = server.local_addr();
    let srv = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let remote = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("p1", echo_port, remote)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    // 占用两个活跃连接：每次建连后都完成一次 echo，证明该连接确实进入了派发路径
    // （活跃计数已递增）。前置探针连接的释放是异步的，会被上限拒绝的连接重试即可，
    // 避免用例依赖时序（否则偶发早退 / 偶发假通过）。
    let mut u1 = connect_and_echo(addr, remote, b"1").await;
    let mut u2 = connect_and_echo(addr, remote, b"2").await;
    let _ = (&mut u1, &mut u2);

    // 第三个连接应被连接上限拒绝（立即关闭）。
    let mut u3 = TcpStream::connect((addr.ip(), remote)).await.unwrap();
    let mut buf = [0u8; 1];
    let r = tokio::time::timeout(Duration::from_secs(2), u3.read(&mut buf))
        .await
        .expect("rejected connection should be closed");
    match r {
        Ok(0) => {}
        Ok(_) => panic!("third connection should be rejected by connection cap"),
        Err(_) => {} // RST 同样视为被拒绝
    }

    drop(u1);
    drop(u2);
    srv.abort();
    cli.abort();
}

/// 建立一条用户连接并完成一次 echo；被连接上限拒绝时短暂重试。
async fn connect_and_echo(addr: SocketAddr, remote_port: u16, data: &[u8]) -> TcpStream {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let attempt = async {
            let mut user = TcpStream::connect((addr.ip(), remote_port)).await?;
            user.write_all(data).await?;
            let mut buf = vec![0u8; data.len()];
            user.read_exact(&mut buf).await?;
            if buf != data {
                return Err(std::io::Error::other("echo mismatch"));
            }
            Ok::<TcpStream, std::io::Error>(user)
        }
        .await;
        match attempt {
            Ok(user) => return user,
            Err(e) => {
                if tokio::time::Instant::now() >= deadline {
                    panic!("could not establish a counted connection: {e}");
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}

#[tokio::test]
async fn tcp_proxy_rapid_connect_disconnect_stays_usable() {
    // 回归：频繁建立/断开同一代理连接后，控制面不应被背压死锁卡住。
    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let cli = start_client(client_config(
        addr,
        vec![tcp_proxy("p1", echo_port, remote)],
        None,
    ))
    .await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    // 高频短连接：连上→回显→断开，重复 50 次。
    let loop_result = tokio::time::timeout(Duration::from_secs(30), async {
        for i in 0..50 {
            let mut s = TcpStream::connect((addr.ip(), remote)).await.unwrap();
            let data = format!("seq-{i}");
            s.write_all(data.as_bytes()).await.unwrap();
            let mut buf = vec![0u8; data.len()];
            s.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, data.as_bytes());
            drop(s);
        }
    })
    .await;
    assert!(
        loop_result.is_ok(),
        "rapid connect/disconnect should not hang the proxy"
    );

    // 结束后仍可正常使用。
    expect_echo(remote, addr, b"still-works").await;

    srv.abort();
    cli.abort();
}

/// 回归：本地服务踢掉空闲预连接后，池中死连接必须被跳过。
///
/// 场景对应 sshd / RDP 服务对空闲预连接的超时关闭（README 中 `pool_size`
/// 建议的根因）。修复前 `pool_size=1` 时用户连接会命中死连接并被立即重置；
/// 修复后服务端出池前探活，跳过死连接并回退按需建立。
#[tokio::test]
async fn pooled_work_conn_skips_local_idle_closed_conn() {
    // 本地服务：接受后 300ms 无数据即关闭（模拟 sshd/RDP 空闲超时）。
    let echo = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let echo_port = echo.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((s, _)) = echo.accept().await {
            tokio::spawn(async move {
                let (mut r, mut w) = tokio::io::split(s);
                let mut buf = [0u8; 4096];
                loop {
                    match tokio::time::timeout(Duration::from_millis(300), r.read(&mut buf)).await {
                        Ok(Ok(0)) | Ok(Err(_)) => break,
                        Ok(Ok(n)) => {
                            if w.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                        Err(_) => break, // 空闲超时：关闭本地连接
                    }
                }
            });
        }
    });

    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    // pool_size=1：预连接会被本地服务关闭，池中留下死连接。
    let mut proxy = tcp_proxy("p1", echo_port, remote);
    proxy.pool_size = 1;
    let cli = start_client(client_config(addr, vec![proxy], None)).await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    // 等池中预连接被本地服务踢掉，再发起用户连接。
    for i in 0..3 {
        tokio::time::sleep(Duration::from_millis(600)).await;
        expect_echo(remote, addr, format!("after-idle-{i}").as_bytes()).await;
    }

    srv.abort();
    cli.abort();
}

/// 安全回归：未认证的工作连接不得注入预热池（否则下一个用户连接会被桥接到攻击者）。
#[tokio::test]
async fn unauthenticated_work_conn_cannot_poison_pool() {
    use rfrp_common::protocol::frame::FrameCodec;
    use rfrp_common::protocol::msg::{Message, StartWorkConn};
    use tokio_util::codec::Encoder;

    let echo_port = spawn_echo().await;
    let (srv, addr) = start_server(server_config(0)).await;
    let remote = free_port();
    let mut proxy = tcp_proxy("p1", echo_port, remote);
    proxy.pool_size = 1; // 池存在，攻击者才有注入目标
    let cli = start_client(client_config(addr, vec![proxy], None)).await;
    assert!(
        wait_for_proxy(addr, remote, Duration::from_secs(5)).await,
        "proxy should become ready"
    );

    // 攻击者直连控制口，尝试把无 token 的工作连接塞进池。
    let mut attacker = TcpStream::connect(addr).await.unwrap();
    let frame = Message::StartWorkConn(StartWorkConn {
        proxy_name: "p1".into(),
        work_id: 0,
        work_conn_token: None,
        compression_level: None,
    })
    .to_frame()
    .unwrap();
    let mut buf = tokio_util::bytes::BytesMut::new();
    FrameCodec.encode(frame, &mut buf).unwrap();
    attacker.write_all(&buf).await.unwrap();

    // 服务端应拒绝并关闭该连接。
    let mut b = [0u8; 1];
    let n = tokio::time::timeout(Duration::from_secs(3), attacker.read(&mut b))
        .await
        .expect("server must close injected work conn")
        .unwrap();
    assert_eq!(n, 0, "injected work conn must be closed");

    // 用户连接必须仍到达真实 echo 服务（池未被污染）。
    expect_echo(remote, addr, b"not-poisoned").await;

    srv.abort();
    cli.abort();
}
