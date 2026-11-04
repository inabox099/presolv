import threading
import time

import dns.flags
import dns.message
import pytest

import presolv
from presolv import (
    ConnectionPoolExhausted, DnsTimeoutError, LameServerError, NetworkError,
    ProtocolError, Query, Resolver,
)

from conftest import closed_tcp_port


def one(r, q):
    (res,) = list(r.resolve([q]))
    return res


# ---- spec §10 matrix ---------------------------------------------------------
def test_timeout_after_retries(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=0.2, retries=1, blacklist_after=None) as r:
        res = one(r, Query(qname="drop.example.com", metadata={"probe_id": "retry-timeout"}))
    assert isinstance(res.error, DnsTimeoutError) and res.response is None and res.index == 0
    assert m.count("drop") == 2  # first attempt + 1 retry
    assert res.status is presolv.ResultStatus.TIMEOUT
    assert res.metadata == {"probe_id": "retry-timeout"}


def test_network_error_connection_refused():
    # Windows CI loopback can be slower than Linux/macOS to signal connection-refused;
    # generous timeout avoids a spurious DnsTimeoutError there.
    with Resolver(nameservers=["127.0.0.1"], timeout=10.0, retries=0, blacklist_after=None) as r:
        q = Query(qname="example.com", protocol="tcp", nameserver="127.0.0.1",
                  port=closed_tcp_port(), metadata={"probe_id": "network"})
        res = one(r, q)
    assert isinstance(res.error, NetworkError)
    assert res.status is presolv.ResultStatus.NETWORK
    assert res.metadata == {"probe_id": "network"}


def test_malformed_response_is_protocol_error_and_not_retried(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=1.0, retries=3) as r:
        res = one(r, Query(qname="short.example.com", metadata={"probe_id": "malformed"}))
    assert isinstance(res.error, ProtocolError)
    assert m.count("short") == 1
    assert res.status is presolv.ResultStatus.PROTOCOL
    assert res.metadata == {"probe_id": "malformed"}


def test_truncated_response_returned_as_is_without_tcp_fallback(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=1.0) as r:
        res = one(r, Query(qname="tc.example.com"))
    assert res.error is None and res.response.flags & dns.flags.TC
    assert m.count(proto="tcp") == 0


# ---- per-query failures are always results -----------------------------------
def test_failures_return_results_with_index_and_metadata(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=0.2, retries=0,
                  blacklist_after=None) as r:
        got = list(r.resolve([
            Query(qname="drop.example.com", metadata={"probe_id": "drop"}),
            Query(qname="slow.example.com", metadata={"probe_id": "slow"}),
        ]))
    # slow answers after 0.3s > timeout 0.2 => both time out
    assert len(got) == 2
    assert all(x.status is presolv.ResultStatus.TIMEOUT for x in got)
    assert all(isinstance(x.error, DnsTimeoutError) and x.response is None for x in got)
    assert {x.index: x.metadata["probe_id"] for x in got} == {0: "drop", 1: "slow"}


def test_mixed_success_and_failure_are_both_results(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=0.2, retries=0) as r:
        got = list(r.resolve([Query(qname="drop.example.com"), Query(qname="ok.example.com")]))
    assert {x.index: x.status for x in got} == {
        0: presolv.ResultStatus.TIMEOUT, 1: presolv.ResultStatus.SUCCESS,
    }


def test_resolve_stream_delivers_failures_to_on_result(mock_dns):
    m = mock_dns()
    got, errors = [], []
    with Resolver(nameservers=[m.ns], timeout=0.2, retries=0) as r:
        r.resolve_stream([
            Query(qname="drop.example.com", metadata={"probe_id": "drop"}),
            Query(qname="ok.example.com", metadata={"probe_id": "ok"}),
        ], got.append, errors.append)
    assert not errors
    assert {x.metadata["probe_id"]: x.status for x in got} == {
        "drop": presolv.ResultStatus.TIMEOUT, "ok": presolv.ResultStatus.SUCCESS,
    }


def test_removed_raise_on_error_option_is_rejected():
    with pytest.raises(TypeError, match="raise_on_error"):
        Resolver(nameservers=[], raise_on_error=True)


# ---- lame-server blacklisting (spec §9) --------------------------------------
def test_blacklist_fail_fast_and_recovery(mock_dns):
    m = mock_dns()
    with Resolver(nameservers=[m.ns], timeout=0.1, retries=0,
                  blacklist_after=2, blacklist_duration=0.5) as r:
        for _ in range(2):
            assert isinstance(one(r, Query(qname="drop.example.com")).error, DnsTimeoutError)
        sent = m.count()
        t = time.time()
        res = one(r, Query(qname="ok.example.com"))
        assert isinstance(res.error, LameServerError)
        assert res.error.nameservers and t < res.error.retry_at <= t + 0.6
        assert m.count() == sent, "no network attempt while blacklisted"
        time.sleep(0.6)
        assert one(r, Query(qname="ok.example.com")).error is None  # recovered


def test_pinned_blacklisted_nameserver_fails_fast(mock_dns):
    dead, good = mock_dns(drop_all=True), mock_dns()
    with Resolver(nameservers=[good.ns], timeout=0.1, retries=0,
                  blacklist_after=1, blacklist_duration=5.0) as r:
        q = Query(qname="example.com", nameserver="127.0.0.1", port=dead.port)
        assert isinstance(one(r, q).error, DnsTimeoutError)
        sent = dead.count()
        assert isinstance(one(r, q).error, LameServerError)
        assert dead.count() == sent
        assert one(r, Query(qname="example.com")).error is None  # default server unaffected


def test_blacklisting_can_be_disabled(mock_dns):
    m = mock_dns(drop_all=True)
    with Resolver(nameservers=[m.ns], timeout=0.05, retries=0, blacklist_after=None) as r:
        errs = [one(r, Query(qname="example.com")).error for _ in range(8)]
    assert all(isinstance(e, DnsTimeoutError) for e in errs)


def test_blacklist_result_carries_retry_at_and_metadata(mock_dns):
    m = mock_dns(drop_all=True)
    with Resolver(nameservers=[m.ns], timeout=0.05, retries=0, blacklist_after=1,
                  blacklist_duration=5.0) as r:
        assert one(r, Query(qname="example.com")).status is presolv.ResultStatus.TIMEOUT
        res = one(r, Query(qname="example.com", metadata={"probe_id": "blacklisted"}))
    assert res.status is presolv.ResultStatus.LAME
    assert isinstance(res.error, LameServerError)
    assert res.error.retry_at > time.time()
    assert res.metadata == {"probe_id": "blacklisted"}


# ---- nameserver selection (spec §9) ------------------------------------------
def test_round_robin_across_default_nameservers(mock_dns):
    a, b = mock_dns(), mock_dns()
    with Resolver(nameservers=[a.ns, b.ns], timeout=1.0) as r:
        for i in range(6):
            assert one(r, Query(qname=f"q{i}.example.com")).error is None
    assert (a.count(), b.count()) == (3, 3)


def test_retry_fails_over_to_next_nameserver(mock_dns):
    dead, good = mock_dns(drop_all=True), mock_dns()
    with Resolver(nameservers=[dead.ns, good.ns], timeout=0.2, retries=1, blacklist_after=None) as r:
        res = one(r, Query(qname="example.com", metadata={"probe_id": "failover"}))
    assert res.error is None
    assert res.nameserver == f"127.0.0.1:{good.port}"
    assert res.status is presolv.ResultStatus.SUCCESS
    assert res.metadata == {"probe_id": "failover"}


# ---- id rewriting (spec §6) --------------------------------------------------
def test_many_messages_with_identical_ids_are_not_confused(mock_dns):
    queries = []
    for i in range(60):
        m = dns.message.make_query(f"host{i}.example.com", "A")
        m.id = 0
        queries.append(Query(m))
    with Resolver(nameservers=[mock_dns().ns], timeout=3.0) as r:
        results = list(r.resolve(queries))
    assert len(results) == 60
    for res in results:
        assert res.error is None and res.response.id == 0
        assert res.response.question[0].name.to_text() == f"host{res.index}.example.com."


# ---- concurrency / backpressure (spec §5.1, §6) ------------------------------
def test_concurrency_bounds_how_far_the_source_is_read(mock_dns):
    pulled = []

    def source():
        for i in range(6):
            pulled.append(i)
            yield Query(qname=f"slow{i}.example.com")  # each takes 0.3 s on the server

    with Resolver(nameservers=[mock_dns().ns], timeout=3.0, concurrency=2) as r:
        it = r.resolve(source())
        time.sleep(0.15)  # 2 in flight, none consumed yet
        assert len(pulled) == 2, pulled
        assert len(list(it)) == 6


def test_slow_consumer_keeps_slots_occupied_until_results_are_consumed(mock_dns):
    pulled = []

    def source():
        for i in range(8):
            pulled.append(i)
            yield Query(qname=f"q{i}.example.com")

    with Resolver(nameservers=[mock_dns().ns], timeout=3.0, concurrency=3) as r:
        it = r.resolve(source())
        time.sleep(0.5)  # all 3 answered quickly, but nothing consumed => no more pulls
        assert len(pulled) == 3
        next(it)
        time.sleep(0.2)
        assert len(pulled) == 4
        it.close()


def test_large_batch_completes(mock_dns):
    n = 1000
    with Resolver(nameservers=[mock_dns().ns], timeout=5.0, concurrency=200) as r:
        results = list(r.resolve(Query(qname=f"q{i}.example.com") for i in range(n)))
    assert sorted(x.index for x in results) == list(range(n))
    assert all(x.error is None for x in results)


def test_concurrent_resolve_calls_have_independent_indexes(mock_dns):
    out = {}

    def run(tag):
        out[tag] = list(r.resolve(
            Query(qname=f"{tag}{i}.example.com", metadata={"probe_id": f"{tag}-{i}"})
            for i in range(40)
        ))

    with Resolver(nameservers=[mock_dns().ns], timeout=3.0, concurrency=50) as r:
        ts = [threading.Thread(target=run, args=(t,)) for t in ("a", "b")]
        [t.start() for t in ts]
        [t.join() for t in ts]
    for tag in ("a", "b"):
        assert sorted(x.index for x in out[tag]) == list(range(40))
        for x in out[tag]:
            assert x.response.question[0].name.to_text().startswith(f"{tag}{x.index}.")
            assert x.metadata == {"probe_id": f"{tag}-{x.index}"}


# ---- rate limit & pool (spec §7) ---------------------------------------------
def test_rate_limit_paces_queries(mock_dns):
    with Resolver(nameservers=[mock_dns().ns], timeout=2.0, rate_limit=20, burst=1) as r:
        t = time.monotonic()
        results = list(r.resolve(Query(qname=f"q{i}.example.com") for i in range(6)))
        elapsed = time.monotonic() - t
    assert all(x.error is None for x in results)
    assert elapsed >= 0.2, elapsed  # 5 intervals of 50 ms after the first immediate token


def test_pool_exhausted_when_cap_reached_by_busy_connection(mock_dns):
    a, b = mock_dns(), mock_dns()

    def src():
        yield Query(qname="slow.example.com")  # each 100ms attempt times out (.3s server delay);
        # retries=3 keeps re-occupying the only pool slot across ~400ms of attempts
        time.sleep(0.03)  # feeder is sequential: guarantees `slow` is in flight first
        yield Query(qname="example.com", nameserver="127.0.0.1", port=b.port,
                    metadata={"probe_id": "pool"})

    with Resolver(nameservers=[a.ns], timeout=0.1, retries=3, pool_size=1) as r:
        res = {x.index: x for x in r.resolve(src())}
    assert isinstance(res[1].error, ConnectionPoolExhausted)
    assert res[1].status is presolv.ResultStatus.POOL_EXHAUSTED
    assert res[1].metadata == {"probe_id": "pool"}
    assert b.count() == 0
