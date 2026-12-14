//! 配置结构、解析与校验。
//!
//! 服务端配置 `[server]`/`[dashboard]`/`[proxy]`/`[log]`，客户端配置
//! `[client]`/`[[proxy]]`/`[log]`。加载后做格式与一致性校验（DESIGN §9）。
//!
//! > 注意：服务端 `[proxy]` 是**单表**（端口范围 / vhost 监听等设置），
//! > 客户端 `[[proxy]]` 是**数组**（每条代理条目）。二者语义不同，分开定义。

mod client;
mod server;

/// `[log]` 日志设置（整段可选），服务端与客户端共用。
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct LogSection {
    #[serde(default)]
    pub level: Option<String>,
    #[serde(default)]
    pub output: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
}

impl LogSection {
    /// 校验日志设置。非法值必须在启动/`--check` 阶段报错，而不是静默回落。
    pub fn validate(&self) -> Result<()> {
        validate_log_values(
            self.level.as_deref(),
            self.output.as_deref(),
            self.format.as_deref(),
        )
    }
}

/// 校验日志 level/output/format（配置文件与 CLI 覆盖共用）。
pub fn validate_log_values(
    level: Option<&str>,
    output: Option<&str>,
    format: Option<&str>,
) -> Result<()> {
    if let Some(level) = level {
        if !matches!(level, "trace" | "debug" | "info" | "warn" | "error") {
            return Err(config(format!(
                "invalid log.level '{level}': expected trace/debug/info/warn/error"
            )));
        }
    }
    if let Some(format) = format {
        if !matches!(format, "text" | "json") {
            return Err(config(format!(
                "invalid log.format '{format}': expected text or json"
            )));
        }
    }
    if let Some(output) = output {
        if output != "stderr" {
            let Some(path) = output.strip_prefix("file:") else {
                return Err(config(format!(
                    "invalid log.output '{output}': expected stderr or file:<path>"
                )));
            };
            if path.trim().is_empty() {
                return Err(config("log.output file: path must not be empty"));
            }
        }
    }
    Ok(())
}

/// 兼容别名：客户端侧日志段与 `LogSection` 相同。
pub use LogSection as ClientLogSection;

pub use client::{ClientConfig, ClientProxy, ClientSection};
pub use server::{DashboardSection, ProxySection, ServerConfig, ServerSection};

use crate::constants::{
    HEARTBEAT_INTERVAL, HEARTBEAT_MAX_SECS, HEARTBEAT_MIN_SECS, HEARTBEAT_TIMEOUT, MAX_DOMAIN_LEN,
};
use crate::error::{config, describe_io_error, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// 压缩等级（`off` + 三个实际等级）。
///
/// 配置里使用小写字符串，协议/内存中使用 `wire()` 的 0..=3。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum CompressionLevel {
    /// 不压缩（默认）。
    #[default]
    Off,
    /// 低等级：低 CPU/低延迟，适合交互式流量。
    Low,
    /// 中等级：平衡压缩率与 CPU。
    Medium,
    /// 高等级：更高压缩率，CPU 开销更大。
    High,
}

impl CompressionLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
        }
    }

    /// 协议中的数值表示（0=off，1=low，2=medium，3=high）。
    pub fn wire(self) -> u8 {
        match self {
            Self::Off => 0,
            Self::Low => 1,
            Self::Medium => 2,
            Self::High => 3,
        }
    }

    /// 从协议数值解析；未知等级返回 `None`。
    pub fn from_wire(level: u8) -> Option<Self> {
        match level {
            0 => Some(Self::Off),
            1 => Some(Self::Low),
            2 => Some(Self::Medium),
            3 => Some(Self::High),
            _ => None,
        }
    }
}

/// 域名格式校验（小写化后使用）：ASCII 字母/数字/连字符，标签 1-63 字节。
///
/// 服务端与客户端共用同一规则，避免客户端校验通过、服务端却接受畸形域名
/// （或反之）。IDN/下划线域名当前不支持。
pub fn is_valid_domain(domain: &str) -> bool {
    if domain.is_empty() || domain.len() > MAX_DOMAIN_LEN {
        return false;
    }
    domain.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
    })
}

/// 加载并校验服务端配置。
pub fn load_server_config(path: &Path) -> Result<ServerConfig> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        config(format!(
            "cannot read {}: {}",
            path.display(),
            describe_io_error(&e)
        ))
    })?;
    let mut cfg: ServerConfig = toml::from_str(&text).map_err(toml_parse_error)?;
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    resolve_opt_path(&mut cfg.server.tls_cert, base);
    resolve_opt_path(&mut cfg.server.tls_key, base);
    resolve_opt_path(&mut cfg.proxy.vhost_tls_cert, base);
    resolve_opt_path(&mut cfg.proxy.vhost_tls_key, base);
    cfg.validate()?;
    tracing::debug!(path = %path.display(), "server config loaded");
    Ok(cfg)
}

/// 加载并校验客户端配置。
pub fn load_client_config(path: &Path) -> Result<ClientConfig> {
    let text = std::fs::read_to_string(path).map_err(|e| {
        config(format!(
            "cannot read {}: {}",
            path.display(),
            describe_io_error(&e)
        ))
    })?;
    let mut cfg: ClientConfig = toml::from_str(&text).map_err(toml_parse_error)?;
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    resolve_opt_path(&mut cfg.client.tls_ca, base);
    cfg.normalize();
    cfg.validate()?;
    tracing::debug!(path = %path.display(), "client config loaded");
    Ok(cfg)
}

/// 将 TOML 解析错误转为不含原始配置行的错误。
///
/// `toml::de::Error` 的 Display 会附带出错行原文，可能包含 token/password；
/// 日志与 CI 输出不应记录这类敏感内容。只保留错误类别和字节位置。
fn toml_parse_error(e: toml::de::Error) -> crate::error::Error {
    let location = e
        .span()
        .map(|span| format!(" at byte {}", span.start))
        .unwrap_or_default();
    config(format!(
        "invalid TOML configuration{location}: {}",
        e.message()
    ))
}

/// 将相对路径解析为相对于配置文件所在目录的路径。
fn resolve_opt_path(value: &mut Option<String>, base: &Path) {
    if let Some(p) = value {
        let path = Path::new(p);
        if path.is_relative() {
            let joined = base.join(path);
            // 文件存在时规范化，去掉路径中的 `..`；不存在时保留 joined 用于后续报错。
            let resolved = joined
                .canonicalize()
                .map(strip_verbatim_prefix)
                .unwrap_or(joined)
                .to_string_lossy()
                .to_string();
            tracing::debug!(original = %p, resolved = %resolved, "resolved relative config path");
            *value = Some(resolved);
        }
    }
}

/// 去掉 Windows `canonicalize` 产生的 `\\?\` / `\\?\UNC\` 前缀。
///
/// 这些前缀会让日志与 `--check` 摘要里出现用户不认识的路径；`std::fs` 两种
/// 形式都能打开。Unix 上通常是 no-op。
fn strip_verbatim_prefix(path: std::path::PathBuf) -> std::path::PathBuf {
    let s = path.to_string_lossy();
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        return std::path::PathBuf::from(format!(r"\\{rest}"));
    }
    if let Some(rest) = s.strip_prefix(r"\\?\") {
        return std::path::PathBuf::from(rest);
    }
    path
}

/// 校验可配置的心跳参数（服务端/客户端共用，DESIGN §8.3 / §9.4）。
///
/// 约束：两项都在 [`HEARTBEAT_MIN_SECS`, `HEARTBEAT_MAX_SECS`] 内，
/// 且超时必须**小于**间隔——否则每轮心跳都会在等待回应时超时，
/// 造成刚建立就判死、无限重连。
pub(crate) fn validate_heartbeat(
    interval_secs: Option<u64>,
    timeout_secs: Option<u64>,
) -> Result<()> {
    for (field, value) in [
        ("heartbeat_interval_secs", interval_secs),
        ("heartbeat_timeout_secs", timeout_secs),
    ] {
        if let Some(v) = value {
            if !(HEARTBEAT_MIN_SECS..=HEARTBEAT_MAX_SECS).contains(&v) {
                return Err(config(format!(
                    "{field} {v} out of range {HEARTBEAT_MIN_SECS}-{HEARTBEAT_MAX_SECS}"
                )));
            }
        }
    }
    let interval = interval_secs.unwrap_or(HEARTBEAT_INTERVAL);
    let timeout = timeout_secs.unwrap_or(HEARTBEAT_TIMEOUT);
    if timeout >= interval {
        return Err(config(format!(
            "heartbeat_timeout_secs {timeout} must be less than heartbeat_interval_secs {interval}"
        )));
    }
    Ok(())
}

/// 说明"为什么必须要 TLS 配置"：点名真正被置位的字段。
///
/// `work_conn_tls` 默认 `true`，因此最小配置（只写 token）必然触发该分支；
/// 报错必须让用户知道是哪个字段在起作用，而不是含糊的 "tls_enable or work_conn_tls"。
pub(crate) fn tls_requirement_reason(tls_enable: bool, work_conn_tls: bool) -> &'static str {
    match (tls_enable, work_conn_tls) {
        (true, true) => "tls_enable=true and work_conn_tls=true",
        (true, false) => "tls_enable=true",
        (false, true) => "work_conn_tls=true (default)",
        (false, false) => "TLS is disabled",
    }
}

/// 纯明文部署的提示语：仅在 `work_conn_tls` 为真时附加（说明如何关闭）。
pub(crate) fn plaintext_hint(work_conn_tls: bool) -> &'static str {
    if work_conn_tls {
        "; set work_conn_tls=false for plaintext work connections"
    } else {
        ""
    }
}

#[cfg(test)]
mod log_tests {
    use super::*;

    #[test]
    fn strips_windows_verbatim_path_prefix() {
        assert_eq!(
            strip_verbatim_prefix(std::path::PathBuf::from(r"\\?\C:\rfrp\cert.pem")),
            std::path::PathBuf::from(r"C:\rfrp\cert.pem")
        );
        assert_eq!(
            strip_verbatim_prefix(std::path::PathBuf::from(r"\\?\UNC\server\share\a.pem")),
            std::path::PathBuf::from(r"\\server\share\a.pem")
        );
        assert_eq!(
            strip_verbatim_prefix(std::path::PathBuf::from("/etc/rfrp/cert.pem")),
            std::path::PathBuf::from("/etc/rfrp/cert.pem")
        );
    }

    #[test]
    fn valid_log_section_passes() {
        let log = LogSection {
            level: Some("debug".into()),
            output: Some("file:/var/log/rfrp/rfrp.log".into()),
            format: Some("json".into()),
        };
        assert!(log.validate().is_ok());
        assert!(LogSection::default().validate().is_ok());
    }

    #[test]
    fn invalid_log_values_are_rejected() {
        for level in ["verbose", "INFO", ""] {
            let log = LogSection {
                level: Some(level.into()),
                ..Default::default()
            };
            assert!(log.validate().is_err(), "level {level:?}");
        }
        for format in ["yaml", "TEXT", ""] {
            let log = LogSection {
                format: Some(format.into()),
                ..Default::default()
            };
            assert!(log.validate().is_err(), "format {format:?}");
        }
        for output in ["stdout", "file:", "file:   ", "file"] {
            let log = LogSection {
                output: Some(output.into()),
                ..Default::default()
            };
            assert!(log.validate().is_err(), "output {output:?}");
        }
    }
}
