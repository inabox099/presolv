from . import _presolv  # noqa: F401
from .errors import (
    ConnectionPoolExhausted,
    DnsTimeoutError,
    LameServerError,
    NetworkError,
    PresolvError,
    ProtocolError,
)
from .query import JSONValue, Metadata, Query
from .resolver import Resolver
from .result import Result, ResultStatus

__all__ = [
    "Resolver", "Query", "Result", "PresolvError", "DnsTimeoutError", "NetworkError",
    "ProtocolError", "ConnectionPoolExhausted", "LameServerError",
    "ResultStatus", "JSONValue", "Metadata",
]
