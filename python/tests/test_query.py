import dns.flags
import dns.message
import pytest

from presolv.query import Query, coerce_query


def test_qname_builds_message():
    q = Query(qname="example.com", rdtype="MX")
    assert q.message.question[0].to_text() == "example.com. IN MX"
    assert q.message.flags & dns.flags.RD


def test_message_used_as_is_and_flags_ignored():
    m = dns.message.make_query("example.com", "A")
    q = Query(m, recursion_desired=False, checking_disabled=True, dnssec_ok=True, flags=dns.flags.AD)
    assert q.message is m and q.message.flags & dns.flags.RD and not q.message.flags & dns.flags.CD


def test_message_and_qname_are_exclusive_and_one_required():
    with pytest.raises(ValueError):
        Query(dns.message.make_query("a.com", "A"), qname="a.com")
    with pytest.raises(ValueError):
        Query()


def test_flag_fields():
    q = Query(qname="example.com", recursion_desired=False, checking_disabled=True, dnssec_ok=True)
    assert not q.message.flags & dns.flags.RD
    assert q.message.flags & dns.flags.CD
    assert q.message.ednsflags & dns.flags.DO


def test_dedicated_flags_win_over_raw_flags():
    q = Query(qname="example.com", recursion_desired=False, flags=dns.flags.RD | dns.flags.AD)
    assert not q.message.flags & dns.flags.RD  # RD cleared after raw flags applied
    assert q.message.flags & dns.flags.AD


@pytest.mark.parametrize("bad", ["tls", "https", "UDP", ""])
def test_unsupported_protocol_raises_value_error(bad):
    with pytest.raises(ValueError):
        Query(qname="example.com", protocol=bad)


@pytest.mark.parametrize("bad", ["8.8.8.8:53", "[::1]", "dns.google", "999.1.1.1", ""])
def test_nameserver_must_be_bare_ip_literal(bad):
    with pytest.raises(ValueError):
        Query(qname="example.com", nameserver=bad)


@pytest.mark.parametrize("ok", ["8.8.8.8", "2001:4860:4860::8888"])
def test_nameserver_accepts_ip_literals(ok):
    assert Query(qname="example.com", nameserver=ok).nameserver == ok


@pytest.mark.parametrize("bad", [0, -1, 65536])
def test_port_validated(bad):
    with pytest.raises(ValueError):
        Query(qname="example.com", port=bad)


def test_coerce_bare_message():
    m = dns.message.make_query("example.com", "A")
    q = coerce_query(m)
    assert isinstance(q, Query) and q.message is m and q.nameserver is None and q.protocol == "udp"
    assert coerce_query(q) is q


def test_coerce_rejects_other_types():
    with pytest.raises(TypeError):
        coerce_query("example.com")


def test_metadata_is_a_deep_snapshot():
    metadata = {"probe_id": 2**100, "context": {"tags": ["first"]}}
    q = Query(qname="example.com", metadata=metadata)
    metadata["context"]["tags"].append("later")
    metadata["probe_id"] = "changed"
    assert q.metadata == {"probe_id": 2**100, "context": {"tags": ["first"]}}


def test_metadata_defaults_are_independent():
    first, second = Query(qname="a.com"), Query(qname="b.com")
    first.metadata["probe_id"] = "first"
    assert second.metadata == {}
    assert coerce_query(dns.message.make_query("c.com", "A")).metadata == {}


@pytest.mark.parametrize("bad", [
    None, [], {"x": object()}, {1: "not a string"},
    {"nested": [{1: "bad"}]}, {"x": (1, 2)}, {"x": {1, 2}},
])
def test_metadata_rejects_non_json_types(bad):
    with pytest.raises(TypeError, match="metadata"):
        Query(qname="example.com", metadata=bad)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -float("inf")])
def test_metadata_rejects_nonfinite_numbers(bad):
    with pytest.raises(ValueError, match="finite"):
        Query(qname="example.com", metadata={"nested": [bad]})


def test_metadata_rejects_cycles_but_allows_shared_containers():
    items = []
    items.append(items)
    with pytest.raises(ValueError, match="cycles"):
        Query(qname="example.com", metadata={"items": items})
    root = {}
    root["self"] = root
    with pytest.raises(ValueError, match="cycles"):
        Query(qname="example.com", metadata=root)
    shared = ["tag"]
    q = Query(qname="example.com", metadata={"a": shared, "b": shared})
    assert q.metadata == {"a": ["tag"], "b": ["tag"]}
    assert q.metadata["a"] is not q.metadata["b"]


def test_metadata_nesting_limit():
    nested = 0
    for _ in range(127):
        nested = [nested]
    assert Query(qname="example.com", metadata={"nested": nested}).metadata["nested"] == nested
    with pytest.raises(ValueError, match="nesting"):
        Query(qname="example.com", metadata={"nested": [nested]})
