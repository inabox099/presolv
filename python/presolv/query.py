from __future__ import annotations

import ipaddress
import math
from dataclasses import dataclass, field
from typing import Dict, List, Literal, Optional, Union

import dns.flags
import dns.message

JSONValue = Union[None, bool, int, float, str, List["JSONValue"], Dict[str, "JSONValue"]]
Metadata = Dict[str, JSONValue]


def snapshot_metadata(metadata: Metadata) -> Metadata:
    active: set[int] = set()

    def copy_value(value: JSONValue) -> JSONValue:
        if value is None or isinstance(value, (str, bool, int)):
            return value
        if isinstance(value, float):
            if not math.isfinite(value):
                raise ValueError("metadata numbers must be finite")
            return value
        if not isinstance(value, (dict, list)):
            raise TypeError("metadata values must be JSON-compatible")
        identity = id(value)
        if identity in active:
            raise ValueError("metadata must not contain cycles")
        if len(active) >= 128:
            raise ValueError("metadata nesting exceeds 128 levels")
        active.add(identity)
        try:
            if isinstance(value, list):
                return [copy_value(item) for item in value]
            return copy_object(value)
        finally:
            active.remove(identity)

    def copy_object(value: Metadata) -> Metadata:
        out: Metadata = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("metadata keys must be strings")
            out[key] = copy_value(item)
        return out

    if not isinstance(metadata, dict):
        raise TypeError("metadata must be a dictionary")
    active.add(id(metadata))
    return copy_object(metadata)


@dataclass(frozen=True)
class Query:
    message: Optional[dns.message.Message] = None
    qname: Optional[str] = None
    rdtype: Union[str, int] = "A"
    nameserver: Optional[str] = None
    port: Optional[int] = None
    protocol: Literal["udp", "tcp"] = "udp"
    recursion_desired: bool = True
    checking_disabled: bool = False
    dnssec_ok: bool = False
    flags: int = 0
    metadata: Metadata = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", snapshot_metadata(self.metadata))
        if self.protocol not in ("udp", "tcp"):
            raise ValueError(f"unsupported protocol: {self.protocol!r}")
        if self.nameserver is not None:
            ipaddress.ip_address(self.nameserver)  # ValueError unless bare IPv4/IPv6 literal
        if self.port is not None and not (0 < self.port < 65536):
            raise ValueError(f"invalid port: {self.port!r}")
        if self.message is not None and self.qname is not None:
            raise ValueError("pass either `message` or `qname`, not both")
        if self.message is None:
            if self.qname is None:
                raise ValueError("Query requires either `message` or `qname`")
            message = dns.message.make_query(
                self.qname, self.rdtype, want_dnssec=self.dnssec_ok
            )
            # raw `flags` first; dedicated fields take precedence over it
            message.flags |= self.flags
            if not self.recursion_desired:
                message.flags &= ~dns.flags.RD
            if self.checking_disabled:
                message.flags |= dns.flags.CD
            object.__setattr__(self, "message", message)


def coerce_query(item: Union[Query, dns.message.Message]) -> Query:
    if isinstance(item, Query):
        return item
    if isinstance(item, dns.message.Message):
        return Query(item)
    raise TypeError(f"expected Query or dns.message.Message, got {type(item).__name__}")
