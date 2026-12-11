"""Non-QUERY opcode support (spec.md §5.2): presolv's engine only reads/rewrites
the 2-byte DNS message ID, so a `dns.update.Update` (DDNS, RFC 2136) passed as
`Query(message=...)` round-trips transparently, same as any other message.
"""
import dns.message
import dns.opcode
import dns.rdataclass
import dns.rdatatype
import dns.rrset
import dns.update

from presolv import Query, Resolver, ResultStatus

from test_behavior import one


def _update(zone="example.com"):
    u = dns.update.Update(zone)
    u.add("host.example.com", 300, "A", "192.0.2.1")
    u.delete("old.example.com", "A")
    return u


def test_update_message_round_trips_over_udp(mock_dns):
    m = mock_dns()
    u = _update()
    with Resolver(nameservers=[m.ns]) as r:
        res = one(r, Query(u))
    assert res.error is None
    assert res.response.id == u.id
    assert dns.opcode.to_text(res.response.opcode()) == "UPDATE"
    assert m.count(proto="udp") == 1


def test_update_message_round_trips_over_tcp(mock_dns):
    m = mock_dns()
    u = _update()
    with Resolver(nameservers=[m.ns]) as r:
        res = one(r, Query(u, protocol="tcp"))
    assert res.error is None
    assert dns.opcode.to_text(res.response.opcode()) == "UPDATE"
    assert m.count(proto="tcp") == 1


def test_update_message_as_dict_response(mock_dns):
    m = mock_dns()
    u = _update()
    with Resolver(nameservers=[m.ns], response_format="dict") as r:
        res = one(r, Query(u))
    assert res.error is None
    assert res.response["opcode"] == "UPDATE"
    # Known quirk (spec.md §5.2): dict keys keep query-section names even for
    # an UPDATE response; contents are still correct, RFC 2136 just names the
    # same positional sections zone/prerequisite/update/additional.
    assert set(res.response) >= {"id", "opcode", "rcode", "question", "answer",
                                  "authority", "additional"}


def test_bare_update_message_uses_resolver_defaults(mock_dns):
    """A bare `dns.update.Update` (no `Query` wrapper) is accepted the same way
    a bare `dns.message.make_query(...)` is (spec.md §5.2)."""
    m = mock_dns()
    u = _update()
    with Resolver(nameservers=[m.ns]) as r:
        res = one(r, u)
    assert res.error is None
    assert res.status is ResultStatus.SUCCESS
