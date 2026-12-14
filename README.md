# rfrp

Rust Fast Reverse Proxy —— 用 Rust + tokio 实现的轻量级反向代理工具，单二进制同时支持服务端与客户端。

## 当前进度

- ✅ M0：workspace / 协议 / 配置 / CLI 骨架
- ✅ M1：TCP 代理全链路
- ✅ M2：心跳、重连、run_id、优雅退出、连接池
- ✅ M3：TLS 控制链路、工作连接 TLS、token 鉴权
- ✅ M4：UDP / HTTP / HTTPS vhost
- ✅ M5：Dashboard / 可观测
- ✅ M6：发布与打包

## 构建

### Linux / macOS

```bash
cargo build --release
```

当前 MSRV 为 **Rust 1.85**（`Cargo.toml` 的 `rust-version`）；CI 的 MSRV job
会用 1.85.0 验证，避免依赖升级悄悄抬高工具链要求。

### 发布产物交叉编译（Debian 开发机）

发布产物固定为 x86_64 两个平台（`x86_64-unknown-linux-gnu`、`x86_64-pc-windows-gnu`），
`make release` 会交叉编译并打包。开发机可以是 amd64，也可以是 arm64（如 Debian 13 on ARM）：

- 各目标的链接器已在 `.cargo/config.toml` 显式指定——arm64 宿主默认可用的 `cc` 是
  aarch64 编译器，若不指定会直接链接失败；
- arm64 宿主需额外安装 x86_64 交叉工具链（提供 `x86_64-linux-gnu-gcc`）：

```bash
sudo apt install -y crossbuild-essential-amd64   # 或 scripts/toolchain-setup.sh 一键装齐
rustup target add x86_64-unknown-linux-gnu x86_64-pc-windows-gnu
make release
```

### Windows（原生）

Windows 发布产物使用 GNU ABI：`.cargo/config.toml` 为 `x86_64-pc-windows-gnu`
目标指定了 `x86_64-w64-mingw32-gcc` 链接器（静态链接 winpthread，产物免 DLL）。
因此原生 Windows 构建需要：

- Rust 工具链：`rustup default stable-x86_64-pc-windows-gnu`（或 `rustup target add` 后显式指定 target）；
- MinGW-w64（提供 `x86_64-w64-mingw32-gcc`）：如 WinLibs / MSYS2 / w64devkit，安装后加入 `PATH`。

```powershell
rustup default stable-x86_64-pc-windows-gnu
cargo build --release
cargo test --all
```

> 也可使用 MSVC 工具链（`x86_64-pc-windows-msvc`）构建 + 运行测试，
> 此时不经过上述 GNU 链接器配置（发布产物仍以 GNU 为准）。

质量门（`make` 需在 bash 环境；Windows 下可直接执行各命令）：

```bash
make ci
# 等价于：cargo fmt --all --check && cargo clippy --all-targets -- -D warnings
#          && cargo build --all && cargo test --all
```

## 发布产物

在 Debian 开发机上一条命令构建两平台产物：

```bash
make release
```

产物输出到 `dist/`：

- Linux x86_64（glibc）`rfrp-<version>-x86_64-linux-gnu.tar.gz`
- Windows x86_64 `rfrp-<version>-x86_64-windows-gnu.zip`

两个包都包含配置模板与一套**发布时生成的自签演示证书**，解包后可直接执行
`./rfrp server -c rfrp-server.toml --check` / `./rfrp client -c rfrp-client.toml --check`。
演示证书的私钥随包分发，**只能用于本地/内网试用，生产必须替换**；发布脚本还会在
打包前用主机架构二进制实际校验包内模板。

同时生成 `SHA256SUMS`。

生成自签证书：

```bash
make gen-cert
```

## 快速启动

示例配置已附带自签证书，可直接本地测试：

```bash
# 终端 1
cargo run -- server -c examples/rfrp-server.toml

# 终端 2
cargo run -- client -c examples/rfrp-client.toml
```

服务端示例监听 `0.0.0.0:7000`（`bind_addr` 默认值，可按需改为回环地址），客户端通过 TLS 连接并注册 TCP 代理。
低内存部署应显式设置 `[server].max_active_connections`（如 2048~4096）；全局代理/域名/预热池
数量分别由 `max_total_proxies`、`max_total_domains`、`max_total_pooled_work_conns` 限制。

启动前可先用 `--check` 只校验配置并打印生效摘要（不监听端口、不建连，不会打印 token 明文；会一并校验 `--grace-secs` 等 CLI 覆盖）：

```bash
rfrp server -c examples/rfrp-server.toml --check
rfrp client -c examples/rfrp-client.toml --check
```

`server_addr`、`bind_addr`、`local_ip` 以及 `--server` / `--bind` 都支持域名（如
`frp.example.com`、`localhost`）；IPv6 字面量写作 `[::1]:7000`。客户端每次重连都会重新
解析 `server_addr`，可跟上 DNS 变更。

其它子命令：

- `rfrp client status -c <config> [--addr <host:port>] [--check]`：查询本地
  `[client].status_addr` 状态端点并打印 `/api/status` 的 JSON；加 `--check` 时只校验
  配置与目标地址，不建立连接。
- `rfrp completions <bash|zsh|fish|powershell|elvish>`：输出 shell 补全脚本。

## 监控与运维

### 服务端 Dashboard

`[dashboard]` 段启用后提供登录保护的只读页面与接口：

```toml
[dashboard]
addr = "127.0.0.1:7500"     # 建议绑回环，或置于反向代理/防火墙之后
user = "admin"
password = "change-me"      # 至少 6 位
session_ttl_secs = 28800    # 会话 Cookie 有效期（默认 8 小时；范围 60~2592000）
cookie_secure = false       # 置于 HTTPS 反向代理之后时置 true（见下）
```

浏览器直接访问 `http://<addr>/` 会看到登录页，输入 `user`/`password` 后以
会话 Cookie（`HttpOnly` + `SameSite=Strict` + `Max-Age`）保持登录，页面顶部可退出登录。
`curl` 等脚本客户端仍可用 `Authorization: Basic` 头访问（未带凭据时返回
`401` + `WWW-Authenticate: Basic`）。

> **`cookie_secure` 何时打开**：该选项给会话 Cookie 加 `Secure` 属性（浏览器只经 HTTPS
> 回传）。Dashboard 默认走明文 HTTP，此时浏览器会**拒绝**回传带 `Secure` 的 Cookie，
> 登录会直接失效——因此默认关闭。只有把 Dashboard 放在 HTTPS 反向代理之后时才置 `true`。

| 端点 | 内容 |
|---|---|
| `GET /login` | 登录页（`POST /login` 提交表单） |
| `GET /logout` | 退出登录（清除会话 Cookie） |
| `GET /` | 看板（KPI 卡片、流量走势、代理卡片含公网端口/域名、会话列表；内嵌初始状态，5s 轮询刷新） |
| `GET /api/status` | JSON：会话与代理清单、pending、UDP 会话、池、指标 |
| `GET /metrics` | Prometheus 文本 |
| `GET /healthz` | 健康检查（**免鉴权、不参与业务限流**）：accept 循环正常返回 `200 ok`，连续失败返回 `503` |

> 会话 Cookie 只保存随机的服务端会话 ID（不再保存凭据），服务端可撤销并执行
> `session_ttl_secs`（默认 8 小时）的 TTL；退出登录会同时撤销服务端会话。
> 在不可信网络暴露 Dashboard 时请启用 HTTPS 反向代理（并置 `cookie_secure = true`），或只绑回环地址。
>
> 看板页面需要启用 JavaScript（首屏用内嵌状态渲染，随后每 5s 轮询 `/api/status`）。

`/metrics` 指标：

```
rfrp_connections_total      累计接受的 TCP/vhost 用户连接
rfrp_active_connections     当前活跃的 TCP/vhost 用户连接
rfrp_active_sessions        总活跃会话（TCP/vhost 连接 + UDP 会话）
rfrp_data_sessions_total    累计总会话（TCP/vhost 连接 + 累计建立的 UDP 会话）
rfrp_bytes_up_total         上行字节（外部 → 本地，含 UDP）
rfrp_bytes_down_total       下行字节（本地 → 外部，含 UDP）
rfrp_sessions               活跃控制会话
rfrp_proxies                已注册代理
rfrp_pending_work           等待工作连接的用户连接
rfrp_udp_sessions           活跃 UDP 会话
rfrp_udp_sessions_total     累计建立的 UDP 会话
rfrp_pooled_work_conns      池中空闲工作连接
rfrp_uptime_seconds         进程运行时长
rfrp_rtt_ms                 控制链路 RTT（毫秒，0=未测得）
rfrp_accepted_total         控制端口累计接受的 TCP 连接（含控制/工作连接）
rfrp_accept_errors_total    accept 错误累计
rfrp_accepting              accept 循环是否正常（1/0）
rfrp_udp_dropped_total      UDP 应用层丢弃的包数（待配对达上限/会话背压；不含内核缓冲溢出）
rfrp_udp_bytes_received_total   UDP 从客户端收到的字节（包含随后被丢弃的包）
rfrp_udp_bytes_forwarded_total  UDP 实际成功入队、准备转发给工作连接的字节
rfrp_heartbeat_resp_dropped_total  控制通道满导致心跳响应被丢弃的次数
rfrp_compressed_work_conns_total   启用压缩的工作连接累计数
rfrp_proxy_bytes_up_total{proxy="…"}     每代理上行字节
rfrp_proxy_bytes_down_total{proxy="…"}   每代理下行字节
rfrp_proxy_connections_total{proxy="…"}  每代理累计连接数
rfrp_proxy_active_connections{proxy="…"} 每代理活跃连接数
```

### UDP 指标观测说明

UDP 没有 TCP 那样的连接状态和送达确认，Dashboard/指标需要按下面语义理解：

- `rfrp_bytes_up_total`：从外部用户侧**收到**的 UDP 字节，包含因待配对上限或会话队列背压而丢弃的包。
- `rfrp_udp_bytes_received_total`：UDP 专属的“收到字节”；`rfrp_udp_bytes_forwarded_total`：实际成功入队并准备转发给工作连接的字节。两者之差可直接看出应用层丢弃量。
- `rfrp_bytes_down_total`：尝试发回用户侧的 UDP 字节，在 `send_to` 之前累加；不代表已送达。
- `rfrp_udp_dropped_total`：只统计**应用层**丢包（pending 上限、队列满/背压），**不包含内核 UDP 接收缓冲溢出**。
- `rfrp_udp_sessions`：当前活跃的已配对 UDP 会话数。
- `rfrp_udp_sessions_total`：进程启动以来累计建立的 UDP 会话数（含同一 client 的工作连接替换）。
- `rfrp_active_sessions` / `rfrp_data_sessions_total`：TCP/vhost 连接 + UDP 会话的聚合展示值，不参与 `MAX_ACTIVE_CONNECTIONS` 容量限制。

怀疑内核丢包时，需要在 frps 主机上额外观测：

```bash
# 查看 UDP 监听与 socket 队列/丢弃计数
ss -lunp
ss -u -a -m 'sport = :<remote_port>'

# Linux 全局 UDP 错误计数（rmem 溢出等）
nstat -az UdpInErrors UdpRcvbufErrors
# 老系统可用：
netstat -su | grep -i -E 'receive buffer|packet receive errors'

# 直接确认包是否到达 frps
sudo tcpdump -ni any udp port <remote_port> -vv
```

如果 `tcpdump` 能看到大量 UDP 包，但应用层 `rfrp_udp_dropped_total` 增长不多、会话吞吐仍差，应优先检查内核 UDP 接收缓冲和 `net.core.rmem_max`，而不是只怀疑 frp 队列。

### 客户端状态端点（可选）

`[client] status_addr` 启用后提供只读状态端点（默认关闭）：

```toml
[client]
status_addr = "127.0.0.1:7400"   # 仅只读、无鉴权，务必绑回环
```

| 端点 | 内容 |
|---|---|
| `GET /` | 状态页（版本、连接状态、uptime、代理清单，5s 自动刷新） |
| `GET /api/status` | JSON：连接状态、服务端地址、代理清单、指标 |
| `GET /metrics` | Prometheus 文本 |
| `GET /healthz` | 隧道健康检查：控制连接已登录返回 `200 ok`，否则 `503` |

客户端指标：`rfrp_client_uptime_seconds`、`rfrp_client_rtt_ms`、`rfrp_client_connected`、`rfrp_client_work_conn_tls`、
`rfrp_client_compression_max`、`rfrp_client_reconnects_total`、`rfrp_client_work_conns_total`、
`rfrp_client_work_conn_failures_total`、`rfrp_client_proxy_register_failures_total`、
`rfrp_client_proxy_register_retry_success_total`。
`/api/status` 的代理条目还包含 `state`（pending/registered/retrying/failed）与 `last_error`，
用于区分“配置里有但实际没注册成功”的代理。

### 日志

`[log]` 段（或 CLI `--log-level/--log-output/--log-format`）控制输出：

```toml
[log]
level = "info"                  # trace/debug/info/warn/error
output = "stderr"               # 或 "file:/var/log/rfrp/rfrp.log"
format = "text"                 # 或 "json"（结构化，便于采集）
```

启动时会打印版本与关键配置摘要（不含 token），便于排障。

### 配置变更后重启

不提供进程内热重载；配置变化后重新启动进程，所有配置从启动路径重新加载。

```bash
# Windows 控制台、直接运行：内置 supervisor
rfrp server -c server.toml --watch-config=restart
rfrp client -c client.toml --watch-config=restart

# systemd / NSSM / WinSW：校验后退出，由服务管理器重启
rfrp server -c server.toml --watch-config=exit
rfrp client -c client.toml --watch-config=exit
```

`--watch-config` 不写值时等价于 `restart`。

**restart 模式**：父进程不监听业务端口，只负责监听配置文件、运行 `--check`
校验、通过 stdin 通知子进程优雅退出并重新启动。配置非法时保留当前子进程；
子进程异常退出时按指数退避重启。每次启动都使用同目录的私有 stage 配置快照
（0600），旧 stage 保留到新子进程确认启动成功；新子进程实际启动失败（包括端口
占用/TLS 加载失败）时，使用旧 stage 启动回退子进程，并持续重试旧配置，避免父进程
直接退出造成长期离线。新子进程通过 ready 后还有 **60 秒观察期**：观察期内退出会
回滚旧 stage，避免“能通过启动检查但运行即崩”的配置反复重启。用户原配置文件不会
被 stage/回滚覆盖。父进程被强杀时，子进程 stdin 会 EOF，从而触发自身优雅退出；
适合 Windows 控制台和没有服务管理器的环境。

> **客户端 restart 模式的就绪语义**：客户端 ready 只在首次登录成功后写；但
> supervisor 对客户端采用“子进程仍存活即视为已启动”的宽松策略——服务端暂时不可达
> 时不会在 30 秒后杀掉它，而是继续监督重试。错误 token / 证书 / 版本仍会因进程
> 快速退出而被识别为启动失败并回滚。

> **systemd 请优先使用 `--watch-config=exit`**：发布包内的 unit 开启了
> `ProtectSystem=strict`，`/etc/rfrp` 只读；restart 模式需要在配置同目录创建 stage
> 快照，在该 hardening 下会失败。exit 模式只做校验与 bind 预检，不需要写 `/etc`。

**exit 模式**：配置变化且校验通过后，进程优雅退出并返回退出码 `75`。系统服务
管理器应配置为在非零退出后重启，例如 systemd `Restart=on-failure`、NSSM 的
exit action 或 WinSW 的 restart。配置非法时进程继续运行；新配置包含旧进程未占用的
监听端口时先做 bind 预检，端口冲突则保留旧进程，避免退出后才发现不可用。

两种模式都只使用文件系统事件（`notify`，非轮询），事件后 300ms 防抖；`--check`
验证配置、证书/私钥可解析性，但不验证端口能否绑定。restart 模式以实际启动子进程
作为端口/资源验证：新 stage 启动失败会回到旧 stage 并重试，不会直接长期离线。
exit 模式对新增监听端口做 bind 预检，未变化的端口由旧进程证明可用；真正重启仍由
服务管理器执行，预检通过后端口被抢占等极端情况仍可能重启失败，建议配合告警和
重启上限。配置变化会造成一次短暂重启，已有连接会断开。`--watch-config` 与
`--check` 同时出现时只检查配置，不启动监听。

## 目录结构

```text
crates/
├── rfrp-common/   # 协议、配置、TLS、鉴权、工具
├── rfrps/         # 服务端库
├── rfrpc/         # 客户端库
└── rfrp-bin/      # 统一二进制入口
```

## 测试

```bash
cargo test --all
```

安全与模糊测试（需额外工具；CI 的 `audit` job 会跑 `cargo audit`）：

```bash
make audit       # cargo audit（依赖漏洞/不维护 crate）
make miri        # 需 nightly + miri：验证鉴权等纯逻辑
make fuzz-smoke  # 需 nightly + cargo-fuzz：帧/配置/压缩解码各 1 万次
```

真实进程级 E2E（仅依赖 Python 3 标准库）覆盖：

- 功能：TCP 并发/大流量、HTTP vhost 域名路由、RDP TCP+UDP 同端口与 Dashboard 统计、
  UDP 多客户端/大包、UDP 会话超时重建、TLS 控制/工作连接、rfrps 重启后重连、UDP 突发后可用性；
- 性能冒烟：TCP 16 MiB 吞吐、短连接 p50/p95 延迟；
- 稳定性：300 次 TCP 连接后的 fd/RSS 回落、20 个 UDP 会话反复创建/清理、
  5 秒 TCP+UDP 混合负载、连续 3 次 rfrps 重启；
- 配置变更重启：服务端/客户端 supervisor 子进程替换、子进程崩溃自动重启、
  非法配置保留旧进程、快速保存防抖、配置删除/重建、CLI 覆盖在 restart/rollback
  后保持、新子进程启动失败回退旧配置、父进程 SIGKILL 后子进程清理、`exit` 退出码 75、
  `--check` 不进入 supervisor。

```bash
make e2e
# 或指定任意 rfrp 二进制
RFRP_BIN=target/release/rfrp python3 scripts/e2e_env.py -v
```

`make e2e` 会先构建并显式使用 `target/debug/rfrp`。性能指标以 `[perf]` 标记输出，
只用于冒烟和人工对比，不是正式基准（正式基准见 `make bench` / `make bench-gate`）。
稳定性指标以 `[stab]` 标记，断言使用宽松上限（如 fd 增长 < 64、RSS 增长 < 256 MiB），
用于发现明显泄漏而不是精确容量评估。脚本每个测试启动独立的 rfrps/rfrpc 进程和临时配置，
结束时清理；断言失败时会输出服务端/客户端日志尾部便于排查。

长时间稳定性测试（soak）：

```bash
make soak                              # 10 分钟冒烟
make soak-long                         # 1 小时 release 标准
make soak-long SOAK_LONG_SECS=28800    # 8 小时
```

soak 持续运行 TCP/UDP 混合负载，周期性注入 rfrps/rfrpc 重启、客户端
`SIGSTOP`/`SIGCONT` 冻结和静默回落检查，每 10 秒采样服务端 Dashboard、客户端
`status_addr`、`/proc` fd/RSS 和日志大小。

- 报告保留在 `target/soak-<时间戳>.jsonl`、`-summary.json`、`-summary.md`；
- 日志临时目录默认保留（`E2E_SOAK_KEEP_LOGS=0` 可在成功时清理）；
- 默认 `E2E_SOAK_STRICT=0` 只采集基线；确认阈值后设 `1` 启用成功率/fd/RSS/静默判定；
- 负载强度、采样间隔、故障注入间隔均可通过 `E2E_SOAK_*` 环境变量调整；
- 全程不需要 root，不修改系统网络配置。

Windows 说明：混沌测试在 Windows 上使用 `GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT)`
验证优雅退出（服务端信号 watcher 同时监听 Ctrl-C/Ctrl-Break）；无控制台环境
（服务/CI）会自动跳过该用例，强制终止用例不依赖控制台、始终运行。

## 注意事项

### 压缩（可选，per-proxy）

TCP/UDP 代理可以按代理启用工作连接压缩：

```toml
[[proxy]]
name = "ssh"
type = "tcp"
local_port = 22
remote_port = 6000
compression = "medium"   # off（默认）| low | medium | high
```

- 仅 **TCP/UDP** 支持；HTTP/HTTPS vhost 配置非 `off` 会启动失败。
- 纯 Rust 实现（`flate2` + `miniz_oxide`），不引入 C 压缩库。
- 实际等级取 `min(代理配置, 服务端支持上限)`；服务端通过 `LoginResp` 下发上限，
  旧服务端不支持时会自动回退为不压缩。
- `low` 适合交互式流量，`medium` 适合普通混合流量，`high` 适合可压缩的大流量。
- 压缩后再 TLS 仍可能泄露密文长度，存在 BREACH/CRIME 类侧信道；默认关闭，
  不建议对含敏感 Cookie/Token 的 HTTP 业务开启。
- 单块原始数据上限 64 KiB，解压输出严格校验；服务端全局最多 1024 条压缩工作连接。

- **Windows 杀毒软件误报**：rfrp 是内网穿透/反代工具，与 frp、nps、ngrok 等同类，Windows 安全软件可能将其归类为 `HackTool`/`RiskWare` 风险工具。二进制已嵌入版本信息/清单/图标以降低启发式误报，但无法消除功能特征归类；加入信任区或代码签名可解决，详见 [docs/WINDOWS_ANTIVIRUS.md](docs/WINDOWS_ANTIVIRUS.md)。Windows 发布前运行时验证项目见 [docs/WINDOWS_VERIFICATION.md](docs/WINDOWS_VERIFICATION.md)。
- **`pool_size` 与有状态服务**：预热会建立一条空闲本地连接，sshd/RDP 等服务可能将其超时踢除。服务端出池前会探活并跳过死连接（自动回退按需建立），因此 `pool_size = 1` 可安全使用；若日志频繁出现 `discarded dead pooled work connection`，说明本地服务踢除较快，预热收益有限但不影响功能。
- **短连接密集 + `work_conn_tls` 时建议 `pool_size = 4`**：实测（见 [docs/BENCHMARKS.md](docs/BENCHMARKS.md)）
  每连接"建连 + 首字节"耗时在 `pool_size=1` 下约 314 µs，提到 4 后降到约 215 µs（−32%）——
  池为 1 时补充连接常常赶不上下一个用户连接，退化成按需 TLS 握手。明文场景 `pool_size=1` 已足够。
- **TCP keepalive 默认启用**（空闲 30s 后探测、间隔 5s，Linux/Windows 一致）：用于空闲长连接（SSH/RDP）在 NAT/防火墙表项过期后的断线感知。可用 `tcp_keepalive_secs` 调整（0 = 禁用）：
  ```toml
  [client]            # 或 [server]
  tcp_keepalive_secs = 30
  ```
- **心跳间隔可配**：控制链路默认 30s 发一次心跳、10s 未收到回应判定失联。弱网/高延迟链路可调大，同城直连想更快感知失联可调小（`heartbeat_timeout_secs` 必须小于 `heartbeat_interval_secs`）：
  ```toml
  [server]                      # 或 [client]，两端各自生效
  heartbeat_interval_secs = 30
  heartbeat_timeout_secs = 10
  ```
- **优雅退出宽限期可配**：`[server].grace_secs`（默认 30，上限 3600）控制停止接收新连接后
  等待在途连接结束的最长时间；也可用 `--grace-secs` 覆盖。
- **HTTP vhost 按连接路由**：rfrps 只按**首个请求**的 `Host`（HTTPS 优先 SNI）选择后端，之后整条连接透传。
  因此不要在同一条 HTTP/1.1 keep-alive 连接上混用多个域名；未匹配到代理的请求会收到 `404 Not Found`
  （而不是被静默断连）。

## 排障

### 代理注册与端口

- **代理注册被拒**：客户端日志会给出稳定错误码（`invalid type` / `invalid field` / `proxy_name exists` /
  `port not allowed` / `port occupied` / `domain conflict` / `internal error`）。`port occupied` 与
  `domain conflict` 为运行时冲突，客户端会自动退避重试（2s→30s，约 2 分钟）；其余为配置问题，需修正配置。
  客户端日志同时带 `hint=` 给出对应的修正方向；服务端日志记录详细原因（端口、占用者、
  不在 `allow_ports` 内的具体端口与允许范围等）。
  `port not allowed` / `internal error` 这类可能随**服务端**配置变化恢复的失败，客户端也会用
  长退避后台重试（固定 30s、最多 20 轮，约 10 分钟）——服务端改完 `allow_ports` 后无需重启
  客户端即可自动注册成功；`invalid field` / `invalid type` 等纯客户端配置错误不重试，修正
  配置并重启客户端即可。
- **`remote_port` 无法绑定**：检查 `allow_ports` 是否放行、端口是否被其他进程占用、是否使用了特权端口（<1024）。

### 服务端连不上（客户端反复 `connect timeout`）

客户端日志出现 `connect timeout` 说明 **TCP 三次握手未完成**（SYN 无响应），问题在
网络/防火墙层而非 rfrp 协议层。服务端新增了判定依据：

- 服务端每 5 分钟输出一条 `rfrps alive` 摘要（含 `accepted_total`）；
- `/metrics` 暴露 `rfrp_accepted_total` / `rfrp_accept_errors_total` / `rfrp_accepting`；
- `/healthz` 直接反映 accept 循环是否正常。

**判定方法**：客户端重试期间观察 `rfrp_accepted_total`：

| 现象 | 结论 |
|---|---|
| 计数**不增长** | SYN 未到达服务端 → 防火墙/网络配置文件/路由/中间设备 |
| 计数**增长**但客户端仍超时 | 连接已到达服务端 → 检查服务端负载/accept 错误（`rfrp_accept_errors_total`） |

Windows 常见原因与检查命令：

```powershell
# 服务端：是否在监听？网络配置文件是否被切成 Public（导致入站规则失效）？
Get-NetTCPConnection -LocalPort <控制端口> -State Listen
Get-NetConnectionProfile
Get-NetFirewallProfile | Select-Object Name,Enabled,DefaultInboundAction
Test-NetConnection 127.0.0.1 -Port <控制端口>     # 本机自测

# 客户端：路由与源地址（多网卡/VPN 场景常见：SYN 从错误接口发出或路由丢失）
Test-NetConnection <服务端IP> -Port <控制端口>
Get-NetRoute -DestinationPrefix <服务端网段>
Get-NetIPAddress | Select-Object IPAddress,InterfaceAlias
```

若为防火墙网络配置文件问题，可为 `rfrp.exe` 添加覆盖"公用网络"的入站规则，或把网络设为"专用"。

> 另外建议：控制端口避免使用 `3389`（与 Windows RDP 冲突/混淆），并为服务端配置
> systemd/nssm 等服务管理器自动重启（accept 循环持续失败会以非零退出码退出）。

### 控制连接与重连

- **控制连接异常**：客户端每 30s 心跳、10s 未收到回应判定失联并重连（指数退避 1s→30s）；
  两个参数均可配置（`heartbeat_interval_secs` / `heartbeat_timeout_secs`，见"注意事项"）；
  心跳看门狗同时覆盖**写侧失效**：出站发送失败（写任务退出或阻塞超时）即判定控制连接
  失效并触发重连 / 会话清理，不会出现"链路半开却一直不重连、服务端不清理"的僵死状态。
- **证书类错误按致命处理**：`tls_ca` / `tls_server_name` 配错（证书校验、协议协商失败）时
  客户端直接退出并打印具体原因，而不是无限退避重连；连接重置/超时等瞬时错误仍会重连。
- **TCP 与 UDP 数据连接的语义差异**：已建立的 **TCP** 数据连接（SSH/RDP 会话）在控制面
  重连期间**不受影响**（有集成测试覆盖）；而 **UDP** 代理会话绑定在控制会话上——控制会话
  被清理时服务端会结束其 UDP 工作连接并释放端口，客户端重连后重新注册、重建会话
  （避免端口被旧会话长期占用导致 `port occupied`）。
- **RTT 观测**：`rfrp_rtt_ms` / `rfrp_client_rtt_ms` 给出控制链路往返时延，可用于判断链路质量与抖动。

### 长连接与空闲会话（RDP/SSH）

- **空闲会话被中间设备回收**：SSH 默认在空闲时不发送任何数据（RDP 协议自带保活），
  若链路中间有 NAT/防火墙，表项过期（常见 30min–2h）后连接会被静默丢弃，表现为终端"卡住"。
  对策：SSH 客户端配置 `ServerAliveInterval 60`（推荐，端到端有效）。
- **TCP keepalive**：默认启用（空闲 30s、探测间隔 5s，Linux/Windows 一致），可用
  `tcp_keepalive_secs` 调整或设为 0 关闭。
- **RDP 可选 UDP 传输**：rfrp 支持 UDP 代理。给 `3389` 同时配置 TCP 与 UDP 代理后，
  RDP 客户端可能协商启用 UDP 传输（弱网/高丢包场景体验更好）。**两个代理必须使用同一个
  `remote_port`**——mstsc 会把 UDP 发往与 TCP 相同的端口；TCP/UDP 是独立的端口空间，
  rfrp 允许（也只有这样配置）才能让 UDP 生效，否则 RDP 会静默回退到纯 TCP。
  注意 UDP 代理会话默认 300s 空闲超时，可通过服务端
  `[server].udp_session_timeout_secs` 调整（RDP-UDP 建议 300-600）。

### 资源与慢速连接防护

- **慢速连接（slowloris）**：控制口 TLS 握手、HTTPS vhost 握手、vhost/Dashboard/状态端点
  的请求头读取均有 10s 整体超时（`TLS_HANDSHAKE_TIMEOUT` / `HTTP_HEAD_TIMEOUT`），
  连接后不发数据不会长期占用资源。
- **UDP 放大防护**：单个 UDP 代理的待配对会话上限 `MAX_PENDING_UDP_SESSIONS`(256)，
  超限丢包并计入 `rfrp_udp_dropped_total`（伪造源地址无法把 1 个 UDP 包放大成大量工作连接）。
- **并发会话上限**：全局控制会话上限 `MAX_SESSIONS`(1024)、单来源 IP 上限
  `MAX_SESSIONS_PER_IP`(256)。登录限速只统计失败次数，因此还需要这道闸门，防止持有效 token
  的客户端用随机 `run_id` 无限建立控制会话；同一 `run_id` 的重连替换不计新增。
- **连接累积**：accept 循环持续回收已完成任务（避免按连接数累积内存）。

### 日志与高延迟链路

- **日志轮转**：`output = "file:/path"` 只追加、不轮转；建议交给 logrotate 或 journald，例如：

  ```
  /var/log/rfrp/*.log {
      daily
      rotate 7
      compress
      missingok
      notifempty
      copytruncate
  }
  ```

- **高带宽时延积链路**：若跨洲/卫星链路跑不满带宽，可考虑启用 BBR
  （`net.ipv4.tcp_congestion_control=bbr`，需内核支持）。rfrp 自身已把数据面 socket
  收发缓冲申请到 512 KiB，但**内核会按 `net.core.rmem_max`/`wmem_max` 截断**
  （系统默认 208 KiB 时实际只生效 416 KiB）——想真正拿到 512 KiB 需
  `sysctl -w net.core.rmem_max=1048576 net.core.wmem_max=1048576`。
  详见 [docs/BENCHMARKS.md](docs/BENCHMARKS.md#socket-缓冲)。

## License

[MIT](LICENSE)
