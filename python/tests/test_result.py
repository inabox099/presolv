import json

import dns.message
import dns.rcode
import pytest

from presolv import Result, ResultStatus, errors
from presolv.resolver import Resolver


@pytest.mark.parametrize("error,status", [
    (None, ResultStatus.SUCCESS),
    (errors.DnsTimeoutError("timeout"), ResultStatus.TIMEOUT),
    (errors.NetworkError("network"), ResultStatus.NETWORK),
    (errors.ProtocolError("protocol"), ResultStatus.PROTOCOL),
    (errors.ConnectionPoolExhausted("pool"), ResultStatus.POOL_EXHAUSTED),
    (errors.LameServerError("lame"), ResultStatus.LAME),
])
def test_status_is_derived_and_json_serializable(error, status):
    response = dns.message.make_query("example.com", "A") if error is None else None
    result = Result(response, error, "127.0.0.1", "udp", 1.0, 0, {"probe_id": "test"})
    assert result.status is status
    assert json.loads(json.dumps({"status": result.status})) == {"status": status.value}
    with pytest.raises(AttributeError):
        result.status = ResultStatus.SUCCESS


@pytest.mark.parametrize("response,error", [
    (None, None), ({}, errors.DnsTimeoutError()), (None, errors.PresolvError()),
])
def test_invalid_result_envelopes_are_rejected(response, error):
    with pytest.raises((TypeError, ValueError)):
        Result(response, error, "", "udp", 0.0, 0, {})


def test_python_conversion_failure_keeps_metadata():
    with Resolver(nameservers=[]) as resolver:
        result = resolver._build_result(
            (7, b"\x00\x01\x02", None, "", "127.0.0.1", "udp", 1.0, [], 0.0,
             '{"probe_id": "unparseable", "context": [null, true]}')
        )
    assert result.status is ResultStatus.PROTOCOL
    assert result.response is None and isinstance(result.error, errors.ProtocolError)
    assert result.error.index == 7
    assert result.metadata == {"probe_id": "unparseable", "context": [None, True]}


@pytest.mark.parametrize("rcode", [dns.rcode.NXDOMAIN, dns.rcode.SERVFAIL])
def test_dns_failure_rcodes_are_successful_results(rcode):
    response = dns.message.make_response(dns.message.make_query("example.com", "A"))
    response.set_rcode(rcode)
    with Resolver(nameservers=[]) as resolver:
        result = resolver._build_result(
            (0, response.to_wire(), None, "", "127.0.0.1", "udp", 1.0, [], 0.0,
             '{"probe_id": "dns-rcode"}')
        )
    assert result.status is ResultStatus.SUCCESS and result.error is None
    assert result.response.rcode() == rcode
    assert result.metadata == {"probe_id": "dns-rcode"}


@pytest.mark.parametrize("wire,kind", [(None, None), (b"wire", "timeout"), (None, "future")])
def test_inconsistent_or_unknown_native_outcomes_surface(wire, kind):
    with Resolver(nameservers=[]) as resolver:
        with pytest.raises(RuntimeError, match="native"):
            resolver._build_result((0, wire, kind, "", "", "udp", 0.0, [], 0.0, "{}"))
