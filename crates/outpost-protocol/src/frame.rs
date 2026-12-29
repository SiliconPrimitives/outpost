use crate::traits::Traits;
use crate::version::UpdateStatus;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerRole {
    Worker,
    Client,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HandshakeMessage {
    Hello(Hello),
    HelloAck(HelloAck),
    HelloReject(HelloReject),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub role: PeerRole,
    pub protocol_version: String,
    pub app_version: String,
    pub peer_id: String,
    #[serde(default)]
    pub traits: Traits,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloAck {
    pub hub_protocol_version: String,
    pub hub_app_version: String,
    pub update_status: UpdateStatus,
    pub heartbeat_interval_ms: u64,
    #[serde(default)]
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloReject {
    pub code: ErrorCode,
    pub hub_protocol_version: String,
    pub hub_app_version: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    IncompatibleProtocol,
    UnsupportedOperation,
    Unauthorized,
    InvalidParams,
    WorkerOffline,
    WorkerNotFound,
    WorkerBusy,
    NoMatchingWorker,
    SessionNotFound,
    SessionPurged,
    DirtyWorktree,
    PatchConflict,
    PathDenied,
    EditTargetNotFound,
    TransferChecksumMismatch,
    TransferError,
    Timeout,
    InternalError,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RpcError {
    pub code: ErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl RpcError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }

    pub fn with_details(code: ErrorCode, message: impl Into<String>, details: Value) -> Self {
        Self {
            code,
            message: message.into(),
            details: Some(details),
        }
    }
}

impl std::fmt::Display for RpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WireMessage {
    Req {
        id: Uuid,
        method: String,
        #[serde(default)]
        params: Value,
    },
    Res {
        id: Uuid,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<RpcError>,
    },
    Evt {
        event: String,
        #[serde(default)]
        data: Value,
    },
}

impl WireMessage {
    pub fn req(method: impl Into<String>, params: Value) -> (Uuid, Self) {
        let id = Uuid::new_v4();
        (
            id,
            WireMessage::Req {
                id,
                method: method.into(),
                params,
            },
        )
    }

    pub fn ok(id: Uuid, result: Value) -> Self {
        WireMessage::Res {
            id,
            ok: true,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Uuid, error: RpcError) -> Self {
        WireMessage::Res {
            id,
            ok: false,
            result: None,
            error: Some(error),
        }
    }

    pub fn evt(event: impl Into<String>, data: Value) -> Self {
        WireMessage::Evt {
            event: event.into(),
            data,
        }
    }
}

/// Binary stream chunk flags.
pub const BINARY_FLAG_DATA: u8 = 0x01;
pub const BINARY_FLAG_EOF: u8 = 0x02;
pub const BINARY_FLAG_ABORT: u8 = 0x04;
pub const BINARY_HEADER_LEN: usize = 16 + 8 + 1;
pub const DEFAULT_CHUNK_SIZE: usize = 256 * 1024;

#[derive(Debug, Error)]
pub enum BinaryFrameError {
    #[error("binary frame too short: {0} bytes (minimum {BINARY_HEADER_LEN})")]
    TooShort(usize),
}

/// Chunked binary frame for host-to-host file and git bundle streaming.
/// Layout: [16B stream_id][8B seq BE][1B flags][N B payload]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryFrame {
    pub stream_id: Uuid,
    pub seq: u64,
    pub flags: u8,
    pub payload: Vec<u8>,
}

impl BinaryFrame {
    pub fn encode(&self) -> Vec<u8> {
        Self::encode_slice(self.stream_id, self.seq, self.flags, &self.payload)
    }

    pub fn encode_slice(stream_id: Uuid, seq: u64, flags: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(BINARY_HEADER_LEN + payload.len());
        out.extend_from_slice(stream_id.as_bytes());
        out.extend_from_slice(&seq.to_be_bytes());
        out.push(flags);
        out.extend_from_slice(payload);
        out
    }

    pub fn decode_ref(bytes: &[u8]) -> Result<(Uuid, u64, u8, &[u8]), BinaryFrameError> {
        if bytes.len() < BINARY_HEADER_LEN {
            return Err(BinaryFrameError::TooShort(bytes.len()));
        }
        let stream_id = Uuid::from_slice(&bytes[0..16]).expect("16 bytes");
        let seq = u64::from_be_bytes(bytes[16..24].try_into().expect("8 bytes"));
        let flags = bytes[24];
        Ok((stream_id, seq, flags, &bytes[25..]))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, BinaryFrameError> {
        let (stream_id, seq, flags, payload) = Self::decode_ref(bytes)?;
        Ok(Self {
            stream_id,
            seq,
            flags,
            payload: payload.to_vec(),
        })
    }

    pub fn peek_stream_id(bytes: &[u8]) -> Result<Uuid, BinaryFrameError> {
        if bytes.len() < BINARY_HEADER_LEN {
            return Err(BinaryFrameError::TooShort(bytes.len()));
        }
        Ok(Uuid::from_slice(&bytes[0..16]).expect("16 bytes"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_binary_frame_roundtrip() {
        let f = BinaryFrame {
            stream_id: Uuid::new_v4(),
            seq: 42,
            flags: BINARY_FLAG_DATA | BINARY_FLAG_EOF,
            payload: b"hello outpost".to_vec(),
        };
        let raw = f.encode();
        assert_eq!(BinaryFrame::peek_stream_id(&raw).unwrap(), f.stream_id);
        let decoded = BinaryFrame::decode(&raw).unwrap();
        assert_eq!(decoded, f);
    }
}
