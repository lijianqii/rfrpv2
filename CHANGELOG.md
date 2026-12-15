# Changelog

本项目遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/) 与
[语义化版本](https://semver.org/lang/zh-CN/)。
版本号见 `Cargo.toml`；发布产物由 `make release` 生成。

## [Unreleased]

## [0.3.0] - 2026-12-15

### Added

- **按代理的工作连接压缩**：`[[proxy]].compression = "off|low|medium|high"`（默认 off），
  仅 TCP/UDP 支持。服务端通过 `LoginResp.compression_max` 协商上限，客户端按
  `min(代理配置, 上限)` 选择实际等级；旧客户端/旧服务端自动降级为不压缩。
  使用纯 Rust `flate2`（`miniz_oxide` 后端），分块压缩（64 KiB 块、9 字节头、
  原始块回退），解压输出严格校验；服务端全局最多 1024 条压缩工作连接。
- **压缩可观测性**：`rfrp_compressed_work_conns_total`、`rfrp_client_compression_max`；
  客户端 `/api/status` 展示每个代理的配置等级与实际生效等级。

### Security

- 升级 `serde_json`、`serde`、`pin-project-lite`，修复 RUSTSEC 告警。


## [0.2.0] - 2026-12-01

### 2026-11-16 加固与一致性修复

- **发布包开箱可用**：打包时为配置模板生成一套自签演示证书（并显著标注仅供试用），
  发布脚本在打包前用主机架构二进制对包内模板实际执行 `--check`。
- **客户端 supervisor 就绪语义**：`--watch-config=restart` 下客户端 30s 内未登录成功
  但子进程仍存活时，不再判启动失败；继续监督重试，错误 token/证书/版本仍会因快速退出
  被识别并回滚。
- **`/healthz` 免限流**：Dashboard 与客户端状态端点的健康检查不再消耗通用请求配额，
  避免共享出口 IP 的探活被 429 误判；普通 429 响应补充 `Retry-After`。
- **vhost 过载返回 503**：达到 `max_active_connections` 时，vhost 用户收到
  `503 + Retry-After`，而不是静默连接重置。
- **`rfrp client status --check`**：只校验配置与目标地址，不建立连接（修正帮助文本与
  实际行为不一致）。
- **客户端退出及时性**：等待 LoginResp 与控制链路 TLS 握手时也监听退出令牌，
  SIGTERM/SIGINT 不再等满 10s；新增“服务端不回 LoginResp 时客户端 3s 内退出”的
  回归测试。
- **控制帧上限收敛**：移除未使用的 16 MiB `FRAME_MAX_PAYLOAD`，统一为 64 KiB
  `CONTROL_FRAME_MAX_PAYLOAD`，并补编码侧边界测试。
- **客户端状态可排障**：`/api/status` 每个代理新增 `state`
  （pending/registered/retrying/failed）与 `last_error`；修正 IPv6 地址拼接。
- **指标补齐**：导出 `rfrp_client_work_conn_tls`；`/api/status` 增加
  `heartbeat_resp_dropped_total`；注册超时/响应通道丢弃计入失败计数。
- **日志安全与校验**：新建日志文件使用 0600；`[log]` 的 level/format/output 在配置
  校验阶段拒绝非法值；`--check` 与启动摘要显示生效的日志设置。
- **清理健壮性瑕疵**：去除配置校验路径的 `expect`；Dashboard 会话表满时淘汰最旧会话
  而不是清空全部；Basic 认证的用户名/密码比较都执行，消除用户名时序旁路；
  修正 HTTP 500/502/504 原因短语与畸形请求应返回 400 的处理。
- **文档与发布元数据**：修正 DESIGN 的依赖表/协议版本/里程碑状态/常量清单；README
  补充 restart 观察期、systemd exit 模式与发布包演示证书说明；Windows PE 版本号由
  `build.rs` 从 `CARGO_PKG_VERSION` 生成；`make all` 与 `make ci` 去重，
  `bench-gate` 使用 `--locked`。
- **MSRV 上调到 1.85**：当前依赖（clap/uuid/proptest 等）已要求 Rust 1.85；
  `Cargo.toml` 的 `rust-version`、DESIGN 与 CI 的 MSRV job 已同步。1.75 工具链
  无法再解析当前锁定的依赖。
- **CI**：新增 GitHub Actions 工作流，覆盖 fmt / clippy / test / MSRV 1.85 /
  Windows 交叉编译 / `cargo audit`。
- **遗留边界修复**：客户端缓存“注册超时后迟到的 NewProxyResp”，下一轮重试直接
  采用，避免服务端已注册成功而客户端收到 `proxy_name exists` 后永久放弃；
  `TaskGroup` 的公开等待入口改为 `close_and_wait`；代理/UDP 监听复用控制口
  已解析的绑定 IP，避免每次注册重复解析域名；UDP 指标拆分为 received/forwarded。
- **低优先级一致性收尾**：未知代理类型映射为 `ProxyType::Unknown` 并返回稳定
  `invalid type` 错误码（不再直接断开控制连接）；CLI 日志覆盖值在 `--check`/启动时
  校验；协议支持版本改用区间表示，消除硬编码列表漂移；明确非 vhost 代理域名
  “单向校验、不预留”的语义并补回归测试；去掉 Windows `canonicalize` 产生的
  `\\?\` 路径前缀；客户端状态端点 `/healthz` 补 `Cache-Control: no-store`；
  生产路径移除剩余的 `expect/unwrap`（TLS 配置、pending 条目、probation、
  `Server::local_addr`）。

### Added

- **`[server].allow_plaintext_control`**：默认拒绝 `work_conn_tls=true` +
  `tls_enable=false` 的混合模式（会把 token/`work_conn_token` 暴露在明文控制链路上）。
  确需该组合时必须显式置 `true`，配置校验与 `Server::new` 两处都会拒绝未声明的启动。
- **`[server].trusted_proxies`**：Dashboard 反向代理信任列表（精确 IP，默认空）。
  仅当 TCP 对端命中列表时才解析 `X-Forwarded-For`，并从右向左逐跳信任；
  直连客户端伪造的 XFF 不会影响限流/失败封禁。
- **Dashboard 会话 Cookie 有效期与 `Secure` 开关**：`[dashboard].session_ttl_secs`
  （默认 8 小时，范围 1 分钟~30 天）给会话 Cookie 加上明确 `Max-Age`——此前 Cookie
  没有过期时间，浏览器会话结束前一直可用；`[dashboard].cookie_secure = true` 给 Cookie
  加 `Secure` 属性（把 Dashboard 放在 HTTPS 反向代理后面时用；默认关闭，因为明文 HTTP
  下浏览器会拒绝回传带 `Secure` 的 Cookie）。
- **逐会话 RTT**：`/api/status` 的每个会话现在各自给出 `rtt_ms`，看板的会话表也新增
  "RTT" 列。此前只有一个全局 `rfrp_rtt_ms`，多会话时被"最后一个回包的会话"覆盖。
- **协议版本协商机制**：服务端按支持区间 `[PROTOCOL_MIN_VERSION, PROTOCOL_VERSION]`
  协商版本并经 `LoginResp.protocol_version` 回传；版本不符时错误信息带出客户端声明版本
  与服务端支持列表，便于直接排障。错误前缀 `version mismatch` 保持不变。
- **`make bench-gate`**：把 release-only 的 UDP 突发回归闸门做成独立目标
  （`cargo test --release -p rfrpc --test udp_burst -- --ignored --nocapture`）。
- **`--check` 配置校验模式**：`rfrp server -c x.toml --check` / `rfrp client -c x.toml --check`
  只加载、覆盖、校验配置并打印生效摘要（token 只显示"已设置 + 长度"，不打印明文），
  不监听端口、不建立连接，便于部署前与 CI 校验。
- **地址支持域名**：`server_addr`、`bind_addr`、`local_ip` 以及 `--server` / `--bind` 均支持
  域名（`frp.example.com`、`localhost`）与 `[IPv6]` 字面量。客户端每次重连都会重新解析
  `server_addr`，可跟上 DNS 变更；本地服务回连改用 `(host, port)` 形式，顺带修正了
  IPv6 字面量拼接成 `::1:22` 的隐患。
- **`rfrp client status`**：查询本地 `[client].status_addr` 端点并打印 `/api/status` 的 JSON，
  不必开浏览器；未启用状态端点时给出配置提示。
- **`rfrp completions <shell>`**：生成 bash / zsh / fish / PowerShell / elvish 补全脚本。
- **`[server].grace_secs`**：优雅退出宽限期从"只能 CLI 覆盖"变为可写入配置（默认 30，上限 3600），
  与其它运行参数一致。
- **看板展示代理细节**：代理卡片新增公网端口 / 域名（此前只有名字与类型，排障要跳到客户端页面）。

### Changed

- **supervisor 观察期（probation）**：`--watch-config=restart` 下新配置子进程写入 ready 后
  保留旧 stage 60s；观察期内子进程退出则回滚旧配置，而不是继续重启新配置。观察期
  通过后才删除旧 stage，避免“能通过启动检查但运行即崩”的配置反复重启。
- **UDP 全局内存/会话预算**：单代理队列 16 MiB、会话 4096 不变；新增所有代理共享的
  64 MiB 队列预算与 16384 活跃会话预算。超出时丢包或拒绝新会话，并计入
  `rfrp_udp_dropped_total`，防止多代理叠加耗尽内存。
- **限流键统一 IPv6 /64**：控制登录、Dashboard、客户端状态端点与首帧握手配额
  均把 IPv6 聚合到 /64，IPv4-mapped IPv6 归一为 IPv4；新增控制口单来源握手并发上限 64，
  vhost HTTP/HTTPS 各自新增单来源认证前并发上限 64，防止一个前缀占满全局未认证名额。
- **Dashboard/状态端点统一安全响应头**：所有 `write_response` 响应增加
  `X-Content-Type-Options: nosniff`、`X-Frame-Options: DENY`、`Referrer-Policy: no-referrer`
  与 CSP（允许本页内联样式/脚本，禁止外部资源与 iframe 嵌套）。
- **资源上限可配置**：`[server]` 新增 `max_active_connections`、`max_total_proxies`、
  `max_total_domains`、`max_total_pooled_work_conns`，用于低内存/多租户部署限制 fd 与内存；
  默认值保持较高以兼容现有部署。
- **supervisor 就绪/停止语义**：restart 模式等待子进程写入 `pid + effective grace` 的
  私有 ready 文件后才判定启动成功，停止时按该 grace + 5s 余量等待，不再固定 3s/10s。
- **`allow_ports` fail-closed**：非空字符串必须至少包含一个有效端口/范围；`","`、`" , "`
  等此前会被解释为“不限制”的配置现在启动失败。空字符串仍表示不限制。
- **TCP/UDP 域名预留调整**：非 vhost 代理仍会检查已有 vhost 域名冲突，但不再预留新域名，
  避免占用全局域名命名空间。
- **Dashboard 认证失败限速**：连续登录/Basic 失败按 IP 短时封禁，成功登录后清除；
  `/healthz` 不受影响。
- **控制通道为心跳响应保留槽位**：批量 `ReqWorkConn`/注册消息在容量不足时等待，
  避免高峰时挤掉 `HeartbeatResp`；新增 `rfrp_heartbeat_resp_dropped_total`。
- **watch-config 加固**：事件通道改为有界，配置为符号链接时同时监听链接与目标目录；
  Windows 文件名比较改为大小写不敏感。
- **systemd/release/日志**：unit 增加 `LimitNOFILE`/`StateDirectory`/`LogsDirectory`；
  release 脚本固定仓库根并使用 `--locked`；新增可选 logrotate 配置（`copytruncate`）。

- **服务端连接错误日志分级**：对端行为（RST/EOF/协议不符、非 rfrp 客户端首帧）降为
  `debug`，不再按 `warn` 刷屏；其余异常仍为 `warn`。
- **数据面 / 渲染路径的分配与锁优化**：
  - `PrependStream` 改用 `Bytes::from(Vec)` 零拷贝接管已读缓冲（vhost 请求头最长 64 KiB，
    此前会再复制一份）。
  - Prometheus 渲染改为 `write!` 直写目标串、标签转义返回 `Cow`，代理多时每轮渲染
    少掉数百次临时 String 分配。
  - 工作连接不再为日志拼接 `host:port` 字符串（改为结构化字段）。
  - `gauges` / `status_json` / 代理注册不再在持 `sessions`（或 `proxy_domains`）锁时
    嵌套获取会话内部表与全局索引，缩短登录/注销路径的等待；`cleanup` 合并为一次加锁收集。
- **HTTP 请求头解析去重**：新增 `rfrp-common::util::http::RequestHead`，Dashboard 与
  客户端状态端点共用（状态端点顺带获得一致的方法/头部处理）；`rfrpc` 不再依赖 `httparse`。
- **`rfrp-bin` 结构整理**：入口只负责解析与分派，子命令执行拆到 `commands`，
  启动摘要 / `--check` 摘要与日志初始化拆到 `summary`。
- **并发控制会话上限**：新增全局 `MAX_SESSIONS`(1024) 与单来源 IP `MAX_SESSIONS_PER_IP`(256)。
  登录限速只统计失败次数，此前持有效 token 的客户端可用随机 `run_id` 无限建立控制会话
  （每个都会注册代理、占用 fd 与内存）；同一 `run_id` 的重连替换不计新增。
- **测试构造器去重**：`Session` / `ClientState` / `ProxyEntry` 的测试构造收敛到各自 crate 的
  `#[cfg(test)]` 助手（`test_session` / `test_state` / `test_entry`），后续增字段只需改一处。
- **清理陈旧的里程碑注释**：`auth` / `control` / 测试文件头部等处的 `M1`–`M5` 标记改为
  描述性文字（DESIGN 中的里程碑记录保留）。
- **帧解码属性测试**：新增 proptest 覆盖"任意字节流不 panic""编解码往返""超长 length 与
  版本不符先于 payload 被拒"，强化协议解析这一攻击面的保障。
- **未提供 `-c` 时返回非零退出码**：此前打印一句提示后返回 0，脚本 / 服务管理器会误判为
  "启动成功"。现改为打印提示（含示例路径与 `--help` 指引）并返回失败码。
- **失败日志补充上下文与可操作提示**：控制 / vhost / Dashboard 端口绑定失败会带上具体地址；
  服务端对 `port not allowed` 记录被拒端口与 `allow_ports` 范围；客户端对不可重试的注册失败
  输出 `hint=` 修正方向；本地服务回连失败日志带上 `local=<host:port>`。
- **配置文件与证书读取失败使用稳定错误文案**（如 `not found (os error 2)`），不再透出操作
  系统本地化文案。
- **共享状态锁改用 `parking_lot::Mutex`**：原 `std::sync::Mutex` 一旦某任务持锁 panic 就会
  中毒，之后所有 `lock().unwrap()` 都跟着 panic，导致相关功能整体失效——这与"保留
  `panic = "unwind"` 让单任务 panic 不影响进程"的设计相悖。现改用无中毒语义的
  `parking_lot::Mutex`（`rfrps` / `rfrpc` / `rfrp-common::util::ratelimit`），并去掉全部
  `lock().unwrap()`。日志写者与测试内的独立锁保持 `std::sync::Mutex`。
- **待处理工作连接改为单周期扫描清理**：原实现为每个按需用户连接派生一个 sleep 任务等待
  `WORK_CONN_TIMEOUT_RFRPS`，高连接速率下会同时存在大量睡眠任务。现由 `Server::run` 里的
  单个 1s 周期任务扫描 `pending` 表（`PendingWork` 记录登记时刻），超时项统一关闭；
  对应单测不再需要真实等待 10s。
- **客户端代理注册重试感知退出信号**：`retry_registration` 的退避等待改为 `select!` 监听
  shutdown，进程退出时不再需要等满一个退避周期（最长约 30s）。
- **客户端注册响应通道不再累积**：`register_one_proxy` 在发送失败 / 响应超时 / 通道关闭时
  移除 `state.resps` 条目，控制循环结束后再统一清空兜底。
- **文档**：README 补充 TCP 与 UDP 数据连接在控制面重连时的语义差异（TCP 数据连接保留、
  UDP 会话随控制会话清理）。

### Fixed

- **会话清理与用户连接分派的竞态**：`dispatch_user_connection` 在入口、统计条目创建后、
  pending 插入后分别校验 `session.stop` 与 `is_current_session`；失效会话不再新建桥接，
  已插入的 pending 会自行回滚。`cleanup` 改为先 abort 监听任务再移除每代理统计，
  避免在途 accept 在统计删除后又创建同名条目。TCP/UDP 的 `ReqWorkConn` 发送任务同时
  监听会话/代理停止信号，控制链路断开时不再等发送超时。
- **vhost 与 Dashboard/状态端点的消息边界歧义**：vhost 请求头拒绝重复 `Host`、
  非法 UTF-8 `Host`、重复 `Content-Length`、重复 `Transfer-Encoding` 以及
  `Content-Length + Transfer-Encoding` 并存；Dashboard/状态端点对同类歧义请求
  返回 400（`RequestHead.framing_error`）。
- **HTTP 响应头与原因短语**：`write_response` 的 `extra_header` 末尾带 `\r\n` 时
  会生成空行提前结束响应头（多个响应头拼接场景）；现统一去掉尾部换行。503
  补回 `Service Unavailable` 原因短语，此前会落回默认 `OK`。
- **配置/CLI 输入校验补齐**：`bind_addr` 空值或含端口被拒；`allow_ports` 端口 0 被拒；
  Dashboard 密码按字符数（≥6）而非字节数校验；客户端代理名与服务端 `NewProxy`
  使用同一套规则（长度、`/`、空白），避免 `--check` 通过但注册失败；`split_host_port`
  拒绝裸 IPv6、多余冒号与 `[域名]:端口`。
- **TOML 解析错误不再回显配置原文**：`toml::de::Error` 的 Display 会附带出错行，
  可能包含 token/password；现只保留错误类别与字节位置。
- **TLS 材料按"可读"校验**：`tls_cert` / `tls_key` / `tls_ca` 从 `Path::is_file()`
  改为实际 `File::open`，覆盖"文件存在但无读权限"，错误信息带 IO 原因。
- **`pool_size > 1` 预热只建 1 条连接**：`spawn_preheat` 原用单任务串行 await，
  而 `handle_work_conn` 建连后会阻塞在桥接等待被使用，循环无法进入下一轮；
  现每个池槽一个独立任务（全局 Semaphore 仍限制并发）。
- **客户端 ready 文件写入时机**：原在 `run_client` 启动时就写，错误 token/证书/版本
  也会被 supervisor 判定为启动成功；现只在首次 `LoginResp.ok=true` 后写
  （`Client::with_ready`），失败配置进入正常回滚。
- **工作连接 TLS 鉴权失败被静默忽略**：证书/主机名校验失败（`Error::Auth`）此前
  只计一次工作连接失败，控制会话仍"健康"并持续重连；现置位 fatal 并取消退出令牌，
  `run()` 返回失败。
- **UDP 运行态被旧会话覆盖**：`register_udp_proxy` 原无条件 `insert`，同 `run_id`
  重连竞态下旧会话晚到会覆盖新会话运行态、随后回滚又删掉新条目；现按
  owner/current 条件插入。
- **`TaskGroup::close` 不唤醒已等待的 `wait`**：active 已为 0 时没有 guard drop
  触发通知，`wait()` 可能永久挂住；现 `close` 主动 `notify_waiters()`。
- **Dashboard 绑定告警与缓存**：非回环绑定告警覆盖所有非回环地址（原来只判
  unspecified）；已认证/健康检查响应加 `Cache-Control: no-store`。
- **控制连接断开后服务端资源延迟约 1 秒才释放**：`Session` 结构里持有一份出站通道的
  `tx` 克隆，`drop(tx)` 并不会关闭通道，写任务的 `rx.recv()` 永远挂起——旧实现把会话
  清理放在写任务 await **之后**，导致写任务只能等 1 秒硬超时被 abort，公网端口、代理监听
  与预热池也随之多占用约 1 秒（客户端以不同 `run_id` 重连时会撞上 `port occupied`）。
  现改为先注销会话并清理资源、再等写任务收尾，端口释放从 ~1020 ms 降到 ~20 ms。
- **会话停止信号的 lost-wakeup**：服务端控制循环与写任务原先用 `Notify::notify_waiters()`
  接收停止信号——该 API **不存储许可**，任务若未恰好处于等待状态就会永久丢失信号。
  现改用 `CancellationToken`（`cancelled()` 每次 poll 都重新检查取消标志，天然免疫）。
- **UDP 监听遇一次 `recv_from` 瞬时错误就永久停止**：Windows 上若此前的 `send_to` 引来
  ICMP port unreachable（例如客户端 UDP 端口已关闭），`recv_from` 会返回一次
  `WSAECONNRESET`，而 socket 之后仍可用；旧实现直接 `break`，导致该 UDP 代理静默失效
  （不再收包、端口却仍绑定，会话清理扫描也一起停）。现改为退避后继续收包（复用
  `AcceptRetry`，含日志抑制）。
- **客户端 TLS 证书/协商失败被当作瞬时错误**：`tls_ca` / `tls_server_name` 配错时客户端
  会无限退避重连且没有明确信号。现按致命处理（与鉴权失败、版本不符一致）并退出，日志
  带上 rustls 的具体原因（如 `invalid peer certificate: UnknownIssuer`）；连接类错误
  （重置/超时）仍按瞬时问题重连。
- **工作连接建立失败后服务端不再重发请求**：客户端因本地服务瞬时不可用而建连失败时，
  服务端只发过一次 `ReqWorkConn`，用户连接只能白等到超时被关闭。现改为在
  `WORK_CONN_TIMEOUT_RFRPS` 窗口内按 `WORK_CONN_REQUEST_INTERVAL_MS`(3s) 周期重发；
  重复请求安全（待处理项按 `work_id` 取走即消费，后到的工作连接会被关闭）。
- **不可自愈的注册失败只在下次重连才重试**：`port not allowed`、`internal error` 这类失败
  现在也纳入后台重试，使用固定 30s、最多 20 轮（约 10 分钟）的长退避——服务端改完
  `allow_ports` 等配置即可自动恢复，不必等客户端重连；`invalid field` / `invalid type`
  等纯客户端配置错误仍不重试。
- **心跳看门狗在写侧失效时不再"装死"（客户端不重连 / 服务端不清理会话）**：心跳任务发送
  `Heartbeat` 失败时（出站通道已关闭，或写任务阻塞超过 `CONTROL_SEND_TIMEOUT` 导致通道满）
  旧实现直接 `continue` 跳过本轮——既不判定超时也不再尝试发送。半开连接（链路静默中断、
  无 FIN/RST）下读侧也不会返回，于是**客户端永久卡住不重连、服务端永久保留会话与其端口**。
  现在发送失败即判定控制连接失效，触发断开/重连；两侧各有回归测试
  `dead_write_side_triggers_heartbeat_disconnect`。
- **控制循环异常退出不再跳过清理**：服务端控制循环里 `Message::from_frame` 解码失败经 `?`
  提前返回，会跳过会话注销与 `cleanup`（幽灵会话、`remote_port` 不释放、心跳/写任务泄漏）；
  客户端同样会泄漏心跳与写任务。登录响应发送失败、客户端登录响应失败/超时也各自漏掉收尾
  （后者还会把控制任务分离、连旧连接一起泄漏）。现统一改为结束循环走收尾路径或显式 `abort`。
- **控制会话清理时结束在途 UDP 工作连接**：会话断开后 `cleanup` 只移除 UDP 代理注册并中止
  监听循环，但已在途的 UDP 工作连接仍持有 `Arc<UdpProxy>`（含 UDP socket），端口不会释放；
  客户端重连后重新注册同一 UDP 代理会持续得到 `port occupied`。现 `UdpProxy` 增加会话级
  `stop` 令牌，`cleanup` 时取消，工作连接据此退出并释放端口。
- **UDP 清理可能误删新会话的映射**：`sweep` 清理过期待配对项时，按源地址无条件删除
  `pending_client` 反查表；若该源地址在此期间已建立**新的**待配对项，映射会被抹掉，
  后续数据报被当成新会话处理（重复请求工作连接 + 丢包）。现在仅当反查表仍指向被清理的
  `work_id` 时才删除，并补了回归测试 `sweep_keeps_newer_pending_for_same_client`。
- **TCP 与 UDP 代理可共用同一 `remote_port`（RDP-UDP 必需）**：客户端配置校验把 TCP/UDP
  混在一个集合里判重，同号配置直接报 `duplicate remote_port`。但 RDP 客户端（mstsc）启用
  UDP 传输时会把 UDP 发往与 TCP **相同**的端口，于是用户只能给 UDP 换号 → UDP 探测打空 →
  **静默回退纯 TCP**（弱网体验变差）。现按协议分别判重（同协议内仍拒绝重复），并新增
  RDP 场景集成测试：同端口 TCP+UDP 同时注册、各自独立通流。
- **性能基准（`cargo bench`）已恢复可用**：协议升到 v2 后，`benches/forward.rs` 里的帧版本仍
  写死 `1`，被 `FrameCodec` 直接拒绝（`unsupported protocol version`），整个基准跑不起来；
  bridge 基准还每轮新建两对 TCP，跑满一万轮后本地端口被 TIME_WAIT 耗尽（`AddrNotAvailable`）。
  现改用 `PROTOCOL_VERSION`，并在**一条常驻连接**上测稳态吞吐（含采样规模限制），
  `docs/BENCHMARKS.md` 同步更新为实测的新基线 + 端到端数据 + `pool_size` 调优建议。
- **辅助监听 accept 出错不再永久退出**：代理端口监听、HTTP/HTTPS vhost 监听、
  Dashboard 与客户端状态端点此前都是"accept 出错即 `break`"——一次瞬时错误
  （`EMFILE`、对端握手期重置）就会让该监听永久停止，而控制连接与进程一切正常，
  用户侧只看到 connection refused，属最难排查的静默故障。现将退避策略抽到
  `util::accept::AcceptRetry`（成功清零、100ms→1s 封顶退避、日志按周期抑制）：
  这些监听**持续重试**直到恢复；主监听保持"连续失败达阈值则以非零码退出交服务管理器
  重启"的原语义，只是改用同一套退避与日志抑制。
- **预热工作连接池加上限**：`pool_size` 是客户端本地配置、不随协议上送，服务端此前
  没有自己的上限——持有有效 `work_conn_token` 的连接可以反复发 `StartWorkConn(work_id=0)`
  把空闲连接灌进池子（每条都是常驻 socket + 内存），直到会话结束。现在单个代理最多
  保留 `MAX_POOLED_WORK_CONNS_PER_PROXY`(32) 条，超出直接关闭并记 `warn`。
- **vhost 路由改为全局域名索引（O(1)）**：`find_proxy_by_domain` 原先持 `sessions` 锁
  遍历所有会话及其 `proxy_domains`，请求量或会话数上升后会把所有 vhost 请求串行化在
  这把锁上（注册路径也是 O(#sessions)）。现新增与 `proxy_index` 对称的
  `domain → (run_id, proxy_name)` 索引，注册时写入、会话清理时移除。
- **TCP/UDP 代理也会校验 `custom_domains` 全局唯一**：此前只有 vhost 代理做域名冲突
  校验，TCP 代理带 `custom_domains` 时会直接登记域名，可能抢占 vhost 域名并让同名
  请求路由到类型不匹配的代理（用户只会看到 404，注册方毫无察觉）。现在所有代理类型
  统一校验与登记。
- **集成测试随机失败（`make ci` 不可靠）**：根因有二 ——
  ① 用例用 `abort()` 关停测试服务端，而代理监听/控制写任务是独立 `tokio::spawn` 出来的，
  abort 只会留下一批仍持有端口与会话的"僵尸服务端"，使重连类用例要么被旧会话假性服务（假通过）、
  要么等不到端口释放（假失败）；② 同一测试二进制并行执行时，macOS 默认 fd 软上限（256）
  被连接数打满，随机报 `TooManyOpenFiles` / `ConnectionReset` / 连接超时。
  现在测试统一改用优雅退出令牌（`TestServer`/`TestClient` 句柄，`Drop` 时自动取消），
  启动时把 fd 软上限提到硬上限，测试端口改为非 ephemeral 区间自增分配（避免与 `bind(0)` 撞号），
  并移除 `tcp_proxy_connection_cap_enforced` 对探针连接释放时序的依赖。
- **`work_conn_tls` 默认值导致的配置报错难以理解**：`work_conn_tls` 默认 `true`，最小配置
  （只写 token）必然因缺少证书/`tls_server_name` 失败，但原报错只说
  "tls_enable or work_conn_tls"，用户无从下手。现报错点名真正触发的字段并给出改法
  （`set work_conn_tls=false for plaintext work connections`）。
- **客户端状态端点限频响应可读**：限频判断移到请求头读取之后（与 Dashboard 一致），
  否则被限频的连接会带着未读请求数据直接关闭，Windows/Linux 发送 RST，客户端拿到连接
  错误而非 429；新增限频集成测试（含 429 断言）。
- **示例配置不再硬编码开发机绝对路径**：`examples/rfrp-{server,client}.toml` 的证书路径
  改为相对配置文件目录（如 `./cert.pem`），使仓库自带的契约测试（`config_files`）与
  `example_smoke` 在任何机器/平台通过，恢复"克隆即可本地测试"。
- **Windows 混沌测试可编译可运行**：`rfrp-bin/tests/chaos.rs` 按平台门控（Unix 用
  SIGTERM/SIGINT/SIGKILL，Windows 用 CTRL_BREAK_EVENT / TerminateProcess），
  修复此前 Windows 下 `cargo test --all` 因 `libc::kill` 无法编译的问题；
  `libc`/`windows-sys` 改为按目标平台的 dev-dependencies。
- **Linux 下 `unused_mut` 告警**：`chaos.rs::rfrp_command` 的 `mut` 仅在 Windows 分支使用，
  Linux 上 `clippy -D warnings` 会失败；改为分平台构造命令，双平台零告警。
- **UDP 背压不再阻塞整代理收包循环**：会话/待配对通道满时改为 `try_send` 丢弃并计入
  `rfrp_udp_dropped_total`（此前 `send().await` 会因单个慢工作连接阻塞该代理所有客户端的数据报）。
- **vhost 代理注册补同名检查**：HTTP/HTTPS 重名与 TCP/UDP 一致返回 `proxy_name exists`，
  不再静默覆盖旧条目。
- **`example_smoke` 固定 Dashboard 端口竞态**：测试中 Dashboard 也改用 OS 分配端口，
  避免 CI/本机 7500 被占用导致偶发失败。

### Changed

- **桥接缓冲复用：已实验并回退（记录负结果）**。动机是 tokio `copy_bidirectional` 每次调用
  都 `vec![0; 32 KiB]`，一条用户连接过两次桥接 = 每连接多 128 KiB 的零初始化。实测改为
  `BytesMut::with_capacity`（不初始化）后：每连接仅省 ~2 µs（缓冲被真实数据填满时零初始化
  开销会被吸收），但为了两方向并发读写同一对 socket 必须用 `tokio::io::split`，它让同一
  socket 的读/写半端共享一把锁，**全双工单流吞吐从 ~1770 降到 ~1560 MiB/s（−11%）**。
  收益与代价不成比例，故回退到 tokio 实现；新增的两个语义测试（半关闭传播、交互小包
  复用）保留，任何实现都适用。数据见 docs/BENCHMARKS.md 的"桥接缓冲复用"一节。
- **分配器：新增可选的 `mimalloc` feature（默认关闭），并给出实测结论**。用自定义
  `GlobalAlloc` 统计：短连接 churn **43.2 次分配 / 159.9 KiB 每连接**，而大流量传输只有
  **0.18 次/MiB**——说明换分配器对吞吐无关，只可能在 churn 场景带来几个百分点的收益
  （成本主体是 tokio 每次桥接 `vec![0; 32 KiB]`，一条用户连接两次桥接 = 128 KiB 清零，
  复用缓冲比换分配器更划算）。macOS 上的 A/B 首轮为 1100 vs 1090 conn/s（噪声内），
  后续轮次因测试端 TIME_WAIT 端口耗尽而失真，故**默认不启用**，仅提供
  `--features mimalloc` 供按需实测（见 docs/BENCHMARKS.md）。
- **支持在 arm64 宿主上构建 x86_64 产物**：开发机可能是 amd64 或 arm64（Debian 13 on ARM），
  而发布产物固定为 x86_64 两个平台。此前只配置了 Windows 目标的链接器，arm64 宿主构建
  `x86_64-unknown-linux-gnu` 时会回退到宿主默认 `cc`（aarch64 编译器）而链接失败。
  现在 `.cargo/config.toml` 显式指定 `[target.x86_64-unknown-linux-gnu] linker =
  x86_64-linux-gnu-gcc`；`scripts/toolchain-setup.sh` 会按宿主架构自动安装
  `crossbuild-essential-amd64` 并校验三个链接器；README / DESIGN 补充 arm64 宿主的
  构建前提与命令（`rustup target add x86_64-unknown-linux-gnu`）。
- **不再提供 musl 静态产物**：发布产物收敛为两个 —— `x86_64-linux-gnu`（`.tar.gz`）
  与 `x86_64-pc-windows-gnu`（`.zip`）。相应地移除了 `.cargo/config.toml` 的 musl 目标配置、
  `scripts/release.sh` 的 musl 构建与打包、`scripts/toolchain-setup.sh` 的 musl 工具链步骤，
  以及 README / DESIGN 中所有 musl 相关内容。
- **全工程整理（配置样板 / 测试辅助 / 依赖 / 工具）**：
  - 测试与单测里的 `ServerSection` / `ClientSection` 字面量（32 处）改用
    `..Default::default()` 收敛默认字段——上次新增心跳配置时被迫改动 24 处字面量，
    今后新增配置字段不再需要这样扫一遍；
  - 测试辅助按主题归位：`rfrpc/tests/common` 拆为 `mod.rs`（核心）+ `udp.rs` + `http.rs`
    并统一再导出，`rfrps/tests` 的 `start_server` / `http_get` / `basic_auth` /
    `dashboard_config` 收敛到 `tests/common`；
  - `vhost::find_proxy_by_domain` 这层薄封装内联为 `ServerState::session_for_domain`
    （上一轮已改成 O(1) 全局索引，封装已无独立语义），测试同步更名；
  - 移除未使用的依赖：`rfrp-common` 的 `anyhow` / `uuid`、`rfrps` 与 `rfrp-bin` 的 `anyhow`；
  - 新增 `scripts/bench-udp.py`（`burst` / `latency` 两个子命令），把此前散落在临时目录的
    UDP 突发与延迟压测固化进仓库，`docs/BENCHMARKS.md` 补上复现方式与波动说明。
- **代码整理（UDP 数据面与测试辅助）**：`util/udp` 按"socket 配置 / 逐帧原语 / 批量路径"
  分区，并删掉重复的分配版读取（只保留一个读取原语）；服务端 UDP 处理抽出
  `remove_pending` / `register_session` / `forward_to_client` / `drain_socket_batch`，
  `handle_udp_work_conn` 主循环只留调度逻辑；测试辅助（UDP echo、代理构造、就绪等待、
  metrics 抓取、日志初始化）统一收敛到 `tests/common`，三个测试文件不再各留一份。
- **UDP 数据面批量化（线格式不变）**：此前每个数据报都要经历"每包一次唤醒 + 每包两次 write
  （TLS 下两个 record）+ 队列深度仅 16"，突发时服务端会大量丢包。现在：收包在同一唤醒内批量
  drain、会话队列 64、服务端按批合并成一次 write、读侧一次 read 解析多帧、双端 UDP 接收缓冲
  best-effort 调大（`UDP_*_BATCH` / `UDP_SESSION_QUEUE_DEPTH` / `UDP_SOCKET_RECV_BUF_BYTES`）。
  **每包仍保留独立的 4 字节长度前缀，线格式未变，无需协议协商。**
  实测单会话突发 2000×1000B（release、独立进程）：应用层丢包 1322 → 65，端到端回收 1.6% → 96.8%；
  RDP 典型速率（≈1000 pps）下丢包为 0。回归用例见 `crates/rfrpc/tests/udp_burst.rs`（`#[ignore]`，
  需 release 运行：`cargo test --release -p rfrpc --test udp_burst -- --ignored`）。
- **代码整理**：`Server::new` 的监听/证书加载拆分为小函数；`register_proxy` 的
  TCP/UDP/vhost 三段重复逻辑合并为统一流程；TLS 缺证书的报错措辞抽到
  `config` 模块一处；测试端口分配（含"非 ephemeral 区间自增 + 可用性探测"）
  下沉到 `rfrp-common::testutil`（`test-support` feature），消除各 crate 的重复副本；
  测试服务端句柄统一为 `TestServer`（不再混用裸 `JoinHandle`）。
- **release 不再使用 `panic = "abort"`**：服务端/客户端是"每条连接一个任务"的模型，
  `panic = "abort"` 会让任何任务级 panic（如锁中毒上的 `unwrap`）直接终止整个进程；
  保留 unwind 后任务级 panic 只影响该任务，进程继续服务其他连接。
- 四个 crate 增加 `#![forbid(unsafe_code)]`；`unsafe` 仅保留在**测试 crate** 中
  （Windows 混沌测试的进程控制、测试用 fd 上限提升），不进入发布产物。
- **Windows 信号处理同时监听 Ctrl-C 与 Ctrl-Break**：服务/脚本/测试可用
  `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT)` 触发优雅退出（CTRL_C_EVENT 无法定向到进程组）。
- **主目录解析更健壮（双平台）**：`HOME`/`USERPROFILE` 为空串时视为缺失，
  Windows 继续回退 `HOMEDRIVE` + `HOMEPATH`；找不到主目录时回退当前目录。
- README：M4–M6 进度标记更新为已完成；修正服务端默认监听描述；
  `rfrp_udp_dropped_total` 说明补充背压丢包；补充 Windows 原生构建与 CI 说明。

### Added

- **心跳参数可配置**：`[server]` / `[client]` 新增 `heartbeat_interval_secs`（默认 30）与
  `heartbeat_timeout_secs`（默认 10，必须小于间隔）。弱网/高延迟链路可调大以降低误判断连，
  低时延直连可调小以更快感知失联；越界或 `timeout >= interval` 在配置校验阶段直接报错。
- **vhost 未命中返回 404**：`Host` 无法匹配任何代理（或代理类型与监听不符）时返回
  `HTTP/1.1 404 Not Found` + `Connection: close`，替代此前的静默断连；请求头本身读不全
  （超时/畸形/提前关闭）仍直接关闭。文档补充"vhost 按连接首请求路由"的语义：
  同一条 keep-alive 连接不要混用多个域名。
- **协议错误码**：`NewProxyResp.error` 统一为稳定错误码
  （`invalid type` / `invalid field` / `proxy_name exists` / `port not allowed` /
  `port occupied` / `domain conflict` / `internal error`，见 DESIGN §6.6），
  客户端据此分类处理；服务端日志记录失败详情（端口、域名占用者等）。
- **代理注册自动重试**：`port occupied` / `domain conflict` 等运行时冲突由客户端后台
  退避重试（2s→30s，约 2 分钟，覆盖旧会话释放端口的窗口），不再出现"连上但代理不可用"。
- **服务端指标补全**：`/metrics` 新增 `rfrp_sessions`、`rfrp_proxies`、`rfrp_pending_work`、
  `rfrp_udp_sessions`、`rfrp_pooled_work_conns`、`rfrp_uptime_seconds`；Dashboard 状态页显示
  版本/uptime/计数并 5s 自动刷新。
- **客户端状态端点（可选）**：`[client] status_addr` 启用 `/`、`/api/status`、`/metrics`，
  含连接状态、重连次数、工作连接与注册失败计数等指标。
- **启动日志摘要**：server/client 启动时打印版本与关键配置（bind、TLS、代理清单、
  allow_ports、dashboard 等；不打印 token）。
- **控制链路 RTT 指标**：由心跳 `ts` 回传计算，暴露 `rfrp_rtt_ms`（服务端）与
  `rfrp_client_rtt_ms`（客户端），并纳入各自 `/api/status`。
- **TLS 1.3 会话恢复**：服务端启用 rustls session ticket（默认不产生票据 → 无法恢复），
  跨网场景下重复握手从 2 RTT 降到 1 RTT（对 `work_conn_tls` + `pool_size = 0` 的
  SSH 场景收益明显）。
- **服务端诊断能力**：`rfrp_accepted_total` / `rfrp_accept_errors_total` / `rfrp_accepting`
  指标、`/healthz` 探活端点、每 5 分钟 `rfrps alive` 摘要日志——用于快速区分
  "SYN 未到达"（网络/防火墙）与"应用层故障"。
- **发布包补全**：Linux tar 与 Windows zip 现包含配置模板、包内 README（快速开始 +
  systemd 安装 + 校验）、LICENSE 与 systemd unit（Linux）。
- 极简 HTTP 工具下沉到 `rfrp-common::util::http`，Dashboard 与客户端状态端点共用。

### Security

- **工作连接鉴权（协议 v2，破坏性变更）**：此前工作连接无任何鉴权——任何能访问控制端口的人
  都可以 `StartWorkConn{proxy_name:<受害代理>, work_id:0}` 把连接注入预热池，使下一个用户连接
  被桥接到攻击者（中间人，可窃取 SSH/RDP 凭据）；也可凭顺序自增的 `work_id` 认领他人的待处理
  用户连接。现 `LoginResp` 下发 per-session 随机 `work_conn_token`，`StartWorkConn` 必须携带，
  服务端校验 token 与代理所属会话一致，并校验 pending 的会话/代理归属。**协议版本升到 2：
  客户端与服务端需同时升级**（旧客户端登录将收到 version mismatch 致命错误）。

### Added

- **补充 5 类边界测试**：TLS 1.3 会话恢复（真实握手指明 `HandshakeKind::Resumed`）、
  TLS 证书校验失败（不可信 CA / server_name 不匹配）、vhost 请求头慢速超时（slowloris）、
  重连退避重置条件（`should_reset_backoff`）、客户端状态端点限频。
- **每代理流量指标**：`rfrp_proxy_bytes_up_total` / `rfrp_proxy_bytes_down_total` /
  `rfrp_proxy_connections_total` / `rfrp_proxy_active_connections`（带 `proxy` 标签），
  Dashboard 状态页与 `/api/status` 同步展示每代理表格。
- **TCP keepalive 可配置且 Windows 生效**：新增 `[server]/[client] tcp_keepalive_secs`
  （默认 30，0 = 禁用）。Windows 此前完全禁用 keepalive，现统一同时设置空闲时间与探测间隔
  （历史问题的根因是只设空闲时间未设间隔），空闲 SSH/RDP 会话在 NAT 表项过期后可由内核探测发现。
- 客户端状态端点新增 `/healthz`（控制连接正常 200，否则 503），供监控/守护进程使用。

### Security

- **登录失败限速**：按来源 IP 统计，窗口（60s）内失败达到 `LOGIN_FAILURE_LIMIT`(10) 次后
  拒绝该 IP 的后续登录（不区分失败原因），防 token 穷举；成功登录清除计数。
- **单会话代理数上限** `MAX_PROXIES_PER_SESSION`(128)，新增错误码 `too many proxies`。

### Fixed

- **UDP 会话清理周期**：由"等于会话超时"改为超时的 1/4，使会话/待配对项实际存活时间接近
  配置超时（此前最坏可达 2× 超时）。
- **客户端状态端点限频**：与 Dashboard 一致（每 IP 100 次/分钟）；限频器下沉到
  `rfrp-common::util::ratelimit` 供两端共用。
- **示例配置 vhost 端口**：由 80/443 改为 8080/8443，避免非特权环境开箱即失败。
- 新增 `make bench` 入口。
- **慢速连接（slowloris）防护**：控制口 TLS 握手、HTTPS vhost 握手、vhost/Dashboard/
  客户端状态端点的请求头读取统一加 10s 整体超时（`TLS_HANDSHAKE_TIMEOUT` /
  `HTTP_HEAD_TIMEOUT`），此前连接后不发数据会长期占用任务与套接字。
- **UDP 待配对会话上限**：单代理上限 `MAX_PENDING_UDP_SESSIONS`(256)，超限丢包并计入
  `rfrp_udp_dropped_total`；此前伪造源地址可将每个 UDP 包放大为一次工作连接请求。
- **Dashboard 限频表不再无限增长**：超过 4096 条目时清理过期项（此前随不同源 IP 持续增长）。
- **重连风暴**：连接存活时间不足 `MIN_STABLE_CONNECTION_SECS`(60s) 时不再重置重连退避，
  避免"建立即断开"场景下的 1s 间隔无限重连。
- **心跳 pong 判定**：改用回传 ts 的时间戳判定（`pong_ts >= 本轮 ts`），消除 `Notify`
  许可残留导致的"漏检一轮"（此前最坏延迟一个心跳周期才检测到失联）。
- **JoinSet 未回收已完成任务**：accept 循环只 spawn 不 join，已完成任务条目持续累积
  （实测约 257 B/连接），长期运行内存持续增长；现运行期持续回收。
- **accept 循环健壮性**：`accept()` 出错不再直接终止循环（瞬时错误退避重试），
  连续失败达到阈值才以**非零退出码**退出，交由服务管理器重启；避免"进程仍在运行
  却不再接受连接"的静默故障。
- **首字节 peek 无超时**：连接后不发任何字节的对端（端口扫描、半开连接）此前会永久
  挂住任务与套接字，现按首帧超时（10s）关闭。
- **客户端静默失联后无法重连**：控制连接半开（对端进程挂起、NAT/防火墙静默丢弃，无
  FIN/RST）时客户端会永久卡住。新增客户端侧心跳看门狗（30s 发送、10s 超时）与控制连接
  建连超时（10s）。
- **池中死连接导致用户连接被重置**：sshd/RDP 等服务踢除空闲预连接后，池中死连接会让
  用户连接立即失败。服务端出池前非阻塞探活，死连接丢弃并回退按需建立，意外数据
  （如 SSH banner）经 `PrependStream` 回灌不丢字节。
- **帧解码 DoS 隐患**：长度上限校验提前到等待 payload 之前，避免恶意头声称超大长度时
  缓冲区无界增长。
- **控制面背压**：关键消息（登录响应、注册响应、按需 ReqWorkConn）带超时发送，非关键
  消息（心跳响应、池补充）改用 `try_send`，控制写任务加 5s 超时，消除背压死锁。
- 连接计数改为原子检查+递增，避免并发尖峰突破 `max_active`。

### Changed

- **数据面桥接缓冲 8 KiB → 32 KiB**：大流量吞吐 +12%（loopback 实测），每连接内存
  约 55–145 KiB（视缓冲使用量）。
- **流量计数批量化**：本地累计、每 256 KiB / 1s / 连接关闭时写入全局计数器，消除高并发
  下多核争用同一 cache line。
- **UDP 下行帧缓冲复用**，高频转发下每包减少一次堆分配。
- 客户端 `pool_size = 1` 现在对 SSH 等有状态服务安全（见 Fixed 第二条），
  原"SSH 建议 `pool_size = 0`"的限制解除。
- README 排障补充：空闲会话保活（SSH `ServerAliveInterval`）、RDP UDP 传输可选方案、
  logrotate 示例、高 BDP 链路（BBR）建议。
- 模块与测试组织整理：`control/mod.rs` → `control.rs`，大模块测试拆到 `<module>/tests.rs`，
  `ServerState`/`PendingWork` 统一从 `state` 导入；四个 crate 补充 `description`。

### Security

- Windows 二进制嵌入 PE 版本信息、应用清单（asInvoker）与图标，降低杀毒软件启发式误报，
  详见 [docs/WINDOWS_ANTIVIRUS.md](docs/WINDOWS_ANTIVIRUS.md)。

## [0.1.0]

首个版本，覆盖 DESIGN 里程碑 M0–M6。

### Added

- 单二进制 CLI：`rfrp server` / `rfrp client`，CLI 参数覆盖配置文件。
- 协议：帧编解码（版本/类型/长度/payload）、9 种控制消息、JSON payload、协议版本协商。
- 鉴权与加密：token 鉴权（常量时间比对）、控制链路 TLS、工作连接 TLS（服务端优先）。
- 代理类型：TCP、UDP（长度前缀分帧 + 会话表）、HTTP vhost（Host 路由）、HTTPS vhost（SNI 路由）。
- 可靠性：心跳保活与超时断连、指数退避重连、`run_id` 复用恢复代理、工作连接池预热
  （`pool_size`，池命中/补充语义 `work_id=0`）、优雅退出（30s 宽限期）。
- 运维：Dashboard（Basic Auth + `/api/status` + `/metrics`）、Prometheus 指标、
  结构化日志（text/json，stderr/file）、systemd unit 示例、交叉编译发布脚本。
- 平台：Linux（gnu）、Windows（MinGW-w64）构建产物；`TCP_NODELAY` 全链路启用。

[Unreleased]: https://github.com/lijianqii/rfrpv2/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/lijianqii/rfrpv2/releases/tag/v0.3.0
[0.2.0]: https://github.com/lijianqii/rfrpv2/releases/tag/v0.2.0
[0.1.0]: https://github.com/lijianqii/rfrpv2/releases/tag/v0.1.0
