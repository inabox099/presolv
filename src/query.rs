use std::net::SocketAddr;

use crate::error::PresolvError;

pub type Metadata = serde_json::Map<String, serde_json::Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum OutcomeStatus {
    Success,
    Timeout,
    Network,
    Protocol,
    PoolExhausted,
    Lame,
}

impl OutcomeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Timeout => "timeout",
            Self::Network => "network",
            Self::Protocol => "protocol",
            Self::PoolExhausted => "pool_exhausted",
            Self::Lame => "lame",
        }
    }
}

impl From<&PresolvError> for OutcomeStatus {
    fn from(error: &PresolvError) -> Self {
        match error {
            PresolvError::Timeout => Self::Timeout,
            PresolvError::Network(_) => Self::Network,
            PresolvError::Protocol(_) => Self::Protocol,
            PresolvError::PoolExhausted => Self::PoolExhausted,
            PresolvError::Lame { .. } => Self::Lame,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Protocol {
    Udp,
    Tcp,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Udp => "udp",
            Protocol::Tcp => "tcp",
        }
    }
    pub fn parse(s: &str) -> Option<Protocol> {
        match s {
            "udp" => Some(Protocol::Udp),
            "tcp" => Some(Protocol::Tcp),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Request {
    pub index: usize,
    pub wire: Vec<u8>,
    pub nameserver: Option<SocketAddr>,
    pub protocol: Protocol,
    pub metadata: Metadata,
}

#[derive(Debug)]
pub struct Outcome {
    pub index: usize,
    pub result: Result<Vec<u8>, PresolvError>,
    pub nameserver: Option<SocketAddr>,
    pub protocol: Protocol,
    pub rtt_ms: f64,
    pub metadata: Metadata,
}

impl Outcome {
    pub fn status(&self) -> OutcomeStatus {
        match &self.result {
            Ok(_) => OutcomeStatus::Success,
            Err(error) => error.into(),
        }
    }
}
