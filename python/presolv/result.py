from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Optional, Union

import dns.message

from .errors import (
    ConnectionPoolExhausted, DnsTimeoutError, LameServerError, NetworkError,
    PresolvError, ProtocolError,
)
from .query import Metadata


class ResultStatus(str, Enum):
    SUCCESS = "success"
    TIMEOUT = "timeout"
    NETWORK = "network"
    PROTOCOL = "protocol"
    POOL_EXHAUSTED = "pool_exhausted"
    LAME = "lame"


_ERROR_STATUSES = {
    DnsTimeoutError: ResultStatus.TIMEOUT,
    NetworkError: ResultStatus.NETWORK,
    ProtocolError: ResultStatus.PROTOCOL,
    ConnectionPoolExhausted: ResultStatus.POOL_EXHAUSTED,
    LameServerError: ResultStatus.LAME,
}


@dataclass(frozen=True)
class Result:
    response: Optional[Union[dns.message.Message, dict]]
    error: Optional[PresolvError]
    nameserver: str
    protocol: str
    rtt_ms: float
    index: int
    metadata: Metadata

    def __post_init__(self) -> None:
        if (self.response is None) == (self.error is None):
            raise ValueError("Result requires exactly one of response or error")
        if self.error is not None:
            _ = self.status

    @property
    def status(self) -> ResultStatus:
        if self.error is None:
            return ResultStatus.SUCCESS
        for cls, status in _ERROR_STATUSES.items():
            if isinstance(self.error, cls):
                return status
        raise TypeError(f"unsupported result error type: {type(self.error).__name__}")
