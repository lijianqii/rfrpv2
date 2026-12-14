//! 控制消息类型（DESIGN §6.2）与 `Message` 编解码封装。
//!
//! 所有 Payload 用 JSON 序列化（DESIGN §6.2.3）。`Message` 在 `Frame` 之上提供
//! 类型安全的收发：`to_frame()` 按消息类型填帧头并序列化 Payload，
//! `from_frame()` 按帧头 `msg_type` 反序列化到对应结构。

use crate::constants::PROTOCOL_VERSION;
use crate::error::{protocol, Result};
use crate::protocol::frame::Frame;
use serde::{Deserialize, Serialize};

// ---- MsgType 常量（DESIGN §6.2）----
pub const MSG_LOGIN: u8 = 0x01;
pub const MSG_LOGIN_RESP: u8 = 0x02;
pub const MSG_NEW_PROXY: u8 = 0x03;
pub const MSG_NEW_PROXY_RESP: u8 = 0x04;
pub const MSG_HEARTBEAT: u8 = 0x05;
pub const MSG_HEARTBEAT_RESP: u8 = 0x06;
pub const MSG_REQ_WORK_CONN: u8 = 0x07;
pub const MSG_START_WORK_CONN: u8 = 0x08;
pub const MSG_CLOSE: u8 = 0x09;

/// 代理类型（小写枚举，见 DESIGN §6.2.1）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyType {
    Tcp,
    Udp,
    Http,
    Https,
    /// 未知/未来类型。反序列化不再直接断开控制连接，而是由服务端返回
    /// `invalid type` 错误码（客户端配置校验也会拒绝）。
    #[serde(other)]
    Unknown,
}

/// 登录鉴权（C→S，不携带 proxy）。DESIGN §6.2。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Login {
    pub run_id: String,
    pub token: String,
    pub version: u8,
}

/// 登录结果（S→C）。`ok=false` 时 `session_id`/`work_conn_tls` 省略。
///
/// 派生 `Default` 便于构造点只写关心的字段（新增可选字段时不必逐处修改）。
/// 注意：默认值 `ok = false`，即“默认构造出来是一次拒绝”。
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct LoginResp {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_conn_tls: Option<bool>,
    /// 工作连接鉴权令牌（per-session 随机值，仅下发给已登录客户端）。
    /// `StartWorkConn` 必须携带，服务端据此校验工作连接归属（DESIGN §6.2.1/§8.2）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_conn_token: Option<String>,
    /// 协商后的协议版本（DESIGN §6.4）。
    ///
    /// 服务端回传本次会话实际使用的版本，客户端据此确认双方语义一致。
    /// 旧版服务端不填该字段时，客户端按“沿用自己声明的版本”处理。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol_version: Option<u8>,
    /// 服务端支持的最高压缩等级（0/省略 = 不支持）。
    ///
    /// 客户端按 `min(代理配置, compression_max)` 决定工作连接压缩等级；
    /// 旧服务端不填该字段，客户端自动回退为不压缩。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression_max: Option<u8>,
}

/// 注册单个代理（C→S）。DESIGN §6.2。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NewProxy {
    pub proxy_name: String,
    pub r#type: ProxyType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_domains: Option<Vec<String>>,
}

/// 注册结果（S→C）。`proxy_name` 与对应 NewProxy 一致（见 §6.1 关联约定）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NewProxyResp {
    pub proxy_name: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `NewProxyResp.error` 的稳定错误码（DESIGN §6.6）。
///
/// 小写英文标识符、**不含变量**（端口号/域名等细节只写服务端日志），
/// 便于客户端按精确匹配分类处理（如对运行时冲突做重试）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyError {
    /// 代理类型非法。
    InvalidType,
    /// 字段缺失或格式错误（含缺失 remote_port / custom_domains）。
    InvalidField,
    /// `proxy_name` 已存在。
    NameExists,
    /// 会话内代理数超过上限。
    TooManyProxies,
    /// 全局域名索引超过上限。
    TooManyDomains,
    /// `remote_port` 超出 `allow_ports`。
    PortNotAllowed,
    /// `remote_port` 被占用（**可重试**：如旧会话尚未释放端口）。
    PortOccupied,
    /// vhost 域名与其他代理冲突（**可重试**）。
    DomainConflict,
    /// 其他内部错误（不可重试）。
    Internal,
}

impl ProxyError {
    /// 协议错误码字符串。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidType => "invalid type",
            Self::InvalidField => "invalid field",
            Self::NameExists => "proxy_name exists",
            Self::TooManyProxies => "too many proxies",
            Self::TooManyDomains => "too many domains",
            Self::PortNotAllowed => "port not allowed",
            Self::PortOccupied => "port occupied",
            Self::DomainConflict => "domain conflict",
            Self::Internal => "internal error",
        }
    }

    /// 是否可重试（运行时冲突，端口/域名释放后可成功）。
    pub fn is_retryable(self) -> bool {
        matches!(self, Self::PortOccupied | Self::DomainConflict)
    }

    /// 是否值得用**较长退避**在后台继续重试。
    ///
    /// 这类失败当前不可自愈，但可能在**不重启客户端**的前提下随服务端配置/状态变化而恢复
    /// （如服务端放宽 `allow_ports`、临时性资源耗尽缓解），因此值得继续尝试；
    /// 而 `invalid field` / `invalid type` 属纯客户端配置错误，重试无意义。
    pub fn is_persistently_retryable(self) -> bool {
        matches!(self, Self::PortNotAllowed | Self::Internal)
    }

    /// 从错误码字符串解析（未知码返回 `None`）。
    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::InvalidType,
            Self::InvalidField,
            Self::NameExists,
            Self::TooManyProxies,
            Self::TooManyDomains,
            Self::PortNotAllowed,
            Self::PortOccupied,
            Self::DomainConflict,
            Self::Internal,
        ]
        .into_iter()
        .find(|e| e.as_str() == code)
    }
}

impl std::fmt::Display for ProxyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// 心跳（双向）。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Heartbeat {
    pub ts: u64,
}

/// 心跳回应（双向），`ts` 原样回传。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HeartbeatResp {
    pub ts: u64,
}

/// 请求建立工作连接（S→C）。`work_id=0` 为补充池场景。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReqWorkConn {
    pub proxy_name: String,
    pub work_id: u64,
}

/// 工作连接首帧（C→S）。其后转透传，`work_id` 透传回传。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StartWorkConn {
    pub proxy_name: String,
    pub work_id: u64,
    /// 工作连接鉴权令牌（来自 `LoginResp.work_conn_token`）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_conn_token: Option<String>,
    /// 本工作连接使用的压缩等级（0/省略 = 原始流）。
    ///
    /// 只允许 TCP/UDP 代理；服务端校验等级不超过 `LoginResp.compression_max`。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression_level: Option<u8>,
}

/// 主动关闭通知（双向，控制连接层）。`reason` 可选。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Close {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// 类型安全的控制消息。
#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    Login(Login),
    LoginResp(LoginResp),
    NewProxy(NewProxy),
    NewProxyResp(NewProxyResp),
    Heartbeat(Heartbeat),
    HeartbeatResp(HeartbeatResp),
    ReqWorkConn(ReqWorkConn),
    StartWorkConn(StartWorkConn),
    Close(Close),
}

impl Message {
    /// 返回该消息对应的 `MsgType` 常量。
    pub fn msg_type(&self) -> u8 {
        match self {
            Message::Login(_) => MSG_LOGIN,
            Message::LoginResp(_) => MSG_LOGIN_RESP,
            Message::NewProxy(_) => MSG_NEW_PROXY,
            Message::NewProxyResp(_) => MSG_NEW_PROXY_RESP,
            Message::Heartbeat(_) => MSG_HEARTBEAT,
            Message::HeartbeatResp(_) => MSG_HEARTBEAT_RESP,
            Message::ReqWorkConn(_) => MSG_REQ_WORK_CONN,
            Message::StartWorkConn(_) => MSG_START_WORK_CONN,
            Message::Close(_) => MSG_CLOSE,
        }
    }

    /// 序列化为 `Frame`（填版本、MsgType，JSON 序列化 Payload）。
    pub fn to_frame(&self) -> Result<Frame> {
        self.to_frame_with_version(PROTOCOL_VERSION)
    }

    /// 按指定协议版本编码为帧（版本协商用，DESIGN §6.4）。
    ///
    /// 服务端回给客户端的帧必须用**协商结果**编码：客户端的帧解码器只接受自己
    /// 声明的版本区间，若服务端用更高的版本编码，低版本客户端会直接拒绝这些帧。
    pub fn to_frame_with_version(&self, version: u8) -> Result<Frame> {
        let payload = match self {
            Message::Login(m) => serde_json::to_vec(m)?,
            Message::LoginResp(m) => serde_json::to_vec(m)?,
            Message::NewProxy(m) => serde_json::to_vec(m)?,
            Message::NewProxyResp(m) => serde_json::to_vec(m)?,
            Message::Heartbeat(m) => serde_json::to_vec(m)?,
            Message::HeartbeatResp(m) => serde_json::to_vec(m)?,
            Message::ReqWorkConn(m) => serde_json::to_vec(m)?,
            Message::StartWorkConn(m) => serde_json::to_vec(m)?,
            Message::Close(m) => serde_json::to_vec(m)?,
        };
        Ok(Frame::new(version, self.msg_type(), payload))
    }

    /// 从 `Frame` 反序列化为 `Message`，按 `msg_type` 分发。
    pub fn from_frame(frame: &Frame) -> Result<Message> {
        let m = match frame.msg_type {
            MSG_LOGIN => Message::Login(serde_json::from_slice(&frame.payload)?),
            MSG_LOGIN_RESP => Message::LoginResp(serde_json::from_slice(&frame.payload)?),
            MSG_NEW_PROXY => Message::NewProxy(serde_json::from_slice(&frame.payload)?),
            MSG_NEW_PROXY_RESP => Message::NewProxyResp(serde_json::from_slice(&frame.payload)?),
            MSG_HEARTBEAT => Message::Heartbeat(serde_json::from_slice(&frame.payload)?),
            MSG_HEARTBEAT_RESP => Message::HeartbeatResp(serde_json::from_slice(&frame.payload)?),
            MSG_REQ_WORK_CONN => Message::ReqWorkConn(serde_json::from_slice(&frame.payload)?),
            MSG_START_WORK_CONN => Message::StartWorkConn(serde_json::from_slice(&frame.payload)?),
            MSG_CLOSE => Message::Close(serde_json::from_slice(&frame.payload)?),
            other => {
                return Err(protocol(format!("unknown msg_type: {other:#x}")));
            }
        };
        Ok(m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::PROTOCOL_MIN_VERSION;

    fn roundtrip(m: Message) {
        let frame = m.to_frame().unwrap();
        assert_eq!(frame.msg_type, m.msg_type());
        let back = Message::from_frame(&frame).unwrap();
        assert_eq!(back, m);
    }

    #[test]
    fn login_roundtrip() {
        roundtrip(Message::Login(Login {
            run_id: "abc".into(),
            token: "secret".into(),
            version: PROTOCOL_VERSION,
        }));
    }

    #[test]
    fn login_resp_ok_omits_optional() {
        // ok=true：不携带 error/session_id/work_conn_tls 时不应序列化出来。
        let m = Message::LoginResp(LoginResp {
            ok: true,
            error: None,
            session_id: None,
            work_conn_tls: None,
            work_conn_token: None,
            protocol_version: None,
            compression_max: None,
        });
        let json = String::from_utf8(m.to_frame().unwrap().payload).unwrap();
        assert!(!json.contains("session_id"));
        assert!(!json.contains("error"));
        roundtrip(m);
    }

    #[test]
    fn login_resp_err_omits_session() {
        let m = Message::LoginResp(LoginResp {
            ok: false,
            error: Some("version mismatch".into()),
            session_id: None,
            work_conn_tls: None,
            work_conn_token: None,
            protocol_version: None,
            compression_max: None,
        });
        let json = String::from_utf8(m.to_frame().unwrap().payload).unwrap();
        assert!(json.contains("version mismatch"));
        assert!(!json.contains("session_id"));
        roundtrip(m);
    }

    #[test]
    fn new_proxy_tcp_roundtrip() {
        roundtrip(Message::NewProxy(NewProxy {
            proxy_name: "ssh".into(),
            r#type: ProxyType::Tcp,
            remote_port: Some(6000),
            custom_domains: None,
        }));
    }

    #[test]
    fn new_proxy_http_roundtrip() {
        roundtrip(Message::NewProxy(NewProxy {
            proxy_name: "web".into(),
            r#type: ProxyType::Https,
            remote_port: None,
            custom_domains: Some(vec!["dev.example.com".into()]),
        }));
    }

    #[test]
    fn all_variants_roundtrip() {
        roundtrip(Message::NewProxyResp(NewProxyResp {
            proxy_name: "ssh".into(),
            ok: true,
            error: None,
        }));
        roundtrip(Message::Heartbeat(Heartbeat { ts: 123 }));
        roundtrip(Message::HeartbeatResp(HeartbeatResp { ts: 123 }));
        roundtrip(Message::ReqWorkConn(ReqWorkConn {
            proxy_name: "ssh".into(),
            work_id: 7,
        }));
        roundtrip(Message::StartWorkConn(StartWorkConn {
            proxy_name: "ssh".into(),
            work_id: 7,
            work_conn_token: None,
            compression_level: None,
        }));
        roundtrip(Message::Close(Close {
            reason: Some("shutdown".into()),
        }));
        roundtrip(Message::Close(Close { reason: None }));
    }

    #[test]
    fn to_frame_with_version_sets_header() {
        // 服务端回帧必须用协商结果编码（DESIGN §6.4）：低版本客户端只接受自己的版本。
        let m = Message::Heartbeat(Heartbeat { ts: 7 });
        let f = m.to_frame_with_version(PROTOCOL_MIN_VERSION).unwrap();
        assert_eq!(f.version, PROTOCOL_MIN_VERSION);
        // 默认编码用当前版本。
        let f = m.to_frame().unwrap();
        assert_eq!(f.version, PROTOCOL_VERSION);
    }

    #[test]
    fn from_frame_unknown_msg_type_errors() {
        let f = crate::protocol::frame::Frame::new(PROTOCOL_VERSION, 0x7f, b"{}".to_vec());
        assert!(Message::from_frame(&f).is_err());
    }

    #[test]
    fn from_frame_invalid_json_payload_errors() {
        let f = crate::protocol::frame::Frame::new(
            PROTOCOL_VERSION,
            MSG_HEARTBEAT,
            b"not-json".to_vec(),
        );
        assert!(Message::from_frame(&f).is_err());
    }

    #[test]
    fn proxy_type_unknown_variant_maps_to_unknown() {
        // 未知类型不再让整帧反序列化失败（否则控制连接会被直接关闭），
        // 而是映射为 Unknown，由服务端返回稳定的 invalid type 错误码。
        assert_eq!(
            serde_json::from_str::<ProxyType>(r#""ftp""#).unwrap(),
            ProxyType::Unknown
        );
    }

    #[test]
    fn compression_fields_roundtrip() {
        let login = Message::LoginResp(LoginResp {
            ok: true,
            compression_max: Some(3),
            ..Default::default()
        });
        let json = String::from_utf8(login.to_frame().unwrap().payload).unwrap();
        assert!(json.contains("\"compression_max\":3"), "{json}");
        roundtrip(login);

        roundtrip(Message::StartWorkConn(StartWorkConn {
            proxy_name: "ssh".into(),
            work_id: 7,
            work_conn_token: Some("tok".into()),
            compression_level: Some(2),
        }));
    }

    #[test]
    fn from_frame_wrong_shape_payload_errors() {
        // 合法 msg_type，但 payload JSON 缺必填字段（结构体形状不匹配）-> 反序列化错误。
        let f = Frame::new(PROTOCOL_VERSION, MSG_HEARTBEAT, b"{}".to_vec());
        assert!(Message::from_frame(&f).is_err());
    }
}

#[cfg(test)]
mod proxy_error_tests {
    use super::ProxyError;

    #[test]
    fn codes_match_design_contract() {
        // DESIGN §6.6：小写英文标识符、不含变量，客户端按精确匹配分类。
        assert_eq!(ProxyError::InvalidType.as_str(), "invalid type");
        assert_eq!(ProxyError::InvalidField.as_str(), "invalid field");
        assert_eq!(ProxyError::NameExists.as_str(), "proxy_name exists");
        assert_eq!(ProxyError::TooManyProxies.as_str(), "too many proxies");
        assert_eq!(ProxyError::TooManyDomains.as_str(), "too many domains");
        assert_eq!(ProxyError::PortNotAllowed.as_str(), "port not allowed");
        assert_eq!(ProxyError::PortOccupied.as_str(), "port occupied");
        assert_eq!(ProxyError::DomainConflict.as_str(), "domain conflict");
        assert_eq!(ProxyError::Internal.as_str(), "internal error");
    }

    #[test]
    fn retryable_classification() {
        assert!(ProxyError::PortOccupied.is_retryable());
        assert!(ProxyError::DomainConflict.is_retryable());
        for e in [
            ProxyError::InvalidType,
            ProxyError::InvalidField,
            ProxyError::NameExists,
            ProxyError::PortNotAllowed,
            ProxyError::Internal,
        ] {
            assert!(!e.is_retryable(), "{e} must not be retryable");
        }
    }

    #[test]
    fn persistently_retryable_classification() {
        // 可能随服务端配置变化恢复：值得长退避继续重试。
        assert!(ProxyError::PortNotAllowed.is_persistently_retryable());
        assert!(ProxyError::Internal.is_persistently_retryable());
        // 纯客户端配置错误 / 立即可重试的运行时冲突：不走长退避列表。
        for e in [
            ProxyError::InvalidType,
            ProxyError::InvalidField,
            ProxyError::NameExists,
            ProxyError::TooManyProxies,
            ProxyError::TooManyDomains,
            ProxyError::PortOccupied,
            ProxyError::DomainConflict,
        ] {
            assert!(!e.is_persistently_retryable(), "{e}");
        }
    }

    #[test]
    fn from_code_roundtrip_and_unknown() {
        for e in [
            ProxyError::InvalidType,
            ProxyError::InvalidField,
            ProxyError::NameExists,
            ProxyError::TooManyProxies,
            ProxyError::TooManyDomains,
            ProxyError::PortNotAllowed,
            ProxyError::PortOccupied,
            ProxyError::DomainConflict,
            ProxyError::Internal,
        ] {
            assert_eq!(ProxyError::from_code(e.as_str()), Some(e));
        }
        assert_eq!(ProxyError::from_code("boom"), None);
        assert_eq!(ProxyError::from_code(""), None);
    }
}
