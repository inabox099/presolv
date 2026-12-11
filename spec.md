# Presolv Specification

## 1. Overview

Presolv is a high-performance DNS resolver Python module. The core engine is written in Rust and exposed to Python as a native extension (via PyO3). Presolv is designed for bulk and streaming DNS resolution workloads: resolving large lists of queries, draining queues, or feeding results to/from message brokers such as Kafka or RabbitMQ.

Design goals:

- **Throughput**: all network I/O in the Rust core is asynchronous (tokio), regardless of how the Python caller interacts with the API.
- **Bounded resource usage**: a global connection pool and a global rate limiter prevent unbounded concurrency against downstream nameservers.
- **Streaming-friendly**: the API accepts and produces iterators/iterables, so it composes naturally with queues, generators, and broker consumer loops without presolv needing to know about any specific broker.
- **Simple responsibility boundary**: the Rust core only moves raw DNS wire bytes and transport metadata. All dnspython-specific knowledge (constructing/parsing `dns.message.Message` objects) lives in a thin Python shim layer.

Response objects are either `dnspython` `Message` objects (default) or a nested dictionary representation of the response message, selectable per `Resolver` instance.

## 2. Features

- Accepts `dnspython` `Message` objects as input queries.
- Uses the OS system resolver configuration as the default nameserver list.
- Each query can specify its own target nameserver and transport protocol.
- Global control over query rate (queries per second).
- Global connection pooling for efficient, bounded concurrent query management.
- All queries are sent asynchronously internally to maximize throughput, regardless of the (synchronous) Python API surface.
- Returns an iterator of DNS query results, yielded in completion order.
- Lame-server detection: nameservers that repeatedly fail to respond are temporarily blacklisted before further queries are sent to them.
- Broker-agnostic streaming: works with plain lists, generators, or generators wrapping a Kafka/RabbitMQ consumer — presolv has no broker-specific dependencies or code.

## 3. Architecture

```mermaid
flowchart LR
    A[Python caller] --> B["presolv.Resolver (Python shim)"]
    B -- "Message.to_wire()" --> C["_presolv native extension (PyO3)"]
    C --> D[tokio runtime]
    D --> E[Global rate limiter]
    E --> F["Global connection pool\n(keyed by nameserver, protocol)"]
    F --> G["tokio sockets\n(udp / tcp)"]
    G -- wire bytes / error --> C
    C -- "wire bytes / error" --> B
    B -- "dns.message.from_wire() or dict" --> A
```

**Responsibility boundary (important):** the Rust core is intentionally agnostic of `dnspython`. It only ever handles:

- input: raw wire bytes (`bytes`) + `nameserver` (`str`) + `protocol` (`str`) + per-call overrides (timeout/retries)
- output: raw wire bytes (`bytes`) on success, or a structured error, plus transport metadata (elapsed time, which nameserver/protocol was used, correlation index)

Caller-supplied metadata is an opaque JSON object to the engine: it is carried
from request to outcome unchanged and never placed on the DNS wire. Rust
`Request` and `Outcome` expose `metadata: Metadata`, where `Metadata` is
`serde_json::Map<String, serde_json::Value>`. Arbitrary-precision JSON numbers
preserve large integer correlation IDs. `Outcome::status()` derives a
`#[non_exhaustive] OutcomeStatus` from its typed result; `as_str()` matches the
Python status values in §5.5. Rust callers must include a wildcard match arm.

One narrow exception: the Rust core reads and rewrites the 2-byte DNS message ID in the wire header for response correlation on shared connections (see §6). It never parses or constructs any other part of the message.

All conversion between `dns.message.Message` objects (or the `dict` response format) and wire bytes happens in the pure-Python shim (`presolv/__init__.py` and `presolv/_convert.py`). This keeps the native extension's PyO3 surface small and reusable, and keeps all `dnspython` version compatibility concerns in Python.

## 4. Repository / module layout

```
presolv/
├── Cargo.toml                   # Rust crate (cdylib+rlib), tokio, tokio-util, rand, socket2 (UDP buffer sizing),
│                                 #   hickory-resolver (system conf only), pyo3 (optional "python" feature)
├── pyproject.toml               # [tool.maturin] build backend
├── src/
│   ├── lib.rs                   # #[pymodule] entry point; registers Resolver, ResultIter, exceptions
│   ├── resolver.rs              # Resolver struct: owns tokio Runtime, RateLimiter, ConnectionPool, config
│   ├── pool.rs                  # Global connection pool (key: (nameserver, protocol))
│   ├── rate_limiter.rs          # Global token-bucket rate limiter
│   ├── health.rs                # Per-nameserver lame-server tracking / blacklist
│   ├── query.rs                 # Internal Query / QueryResult structs
│   ├── wire.rs                  # DNS message-ID read/write on raw wire bytes
│   ├── demux.rs                 # per-connection ID rewriting / response correlation registry
│   ├── transport.rs             # pooled udp/tcp connections on tokio sockets (generous SO_RCVBUF/SNDBUF)
│   ├── python.rs                # PyO3 bindings (NativeEngine, Session) — feature = "python"
│   └── error.rs                 # PresolvError enum <-> Python exception mapping
├── python/
│   └── presolv/
│       ├── __init__.py          # Public API re-exports: Resolver, Query, Result, errors
│       ├── query.py             # Query dataclass
│       ├── result.py            # Result dataclass
│       ├── resolver.py          # Resolver: resolve / resolve_stream / close
│       ├── errors.py            # PresolvError hierarchy (pure Python wrappers)
│       ├── _convert.py          # wire bytes <-> dns.message.Message / dict conversion
│       └── _presolv.pyi         # Type stubs for the native extension module
├── tests/                       # Rust integration tests (cargo test), mock DNS responder
└── python/tests/                # pytest suite (unit + integration against mock responder)
```

## 5. Python API reference

### 5.1 `Resolver`

```python
class Resolver:
    def __init__(
        self,
        nameservers: list[str | tuple[str, int]] | None = None,
        timeout: float = 5.0,
        retries: int = 2,
        rate_limit: float | None = None,
        burst: int | None = None,
        pool_size: int = 100,
        idle_timeout: float = 60.0,
        concurrency: int = 1000,
        response_format: Literal["message", "dict"] = "message",
        blacklist_after: int | None = 5,
        blacklist_duration: float = 30.0,
        worker_threads: int | None = None,
    ) -> None: ...
```

| Parameter | Default | Meaning |
|---|---|---|
| `nameservers` | `None` | Default nameserver(s) used when a `Query` omits one. Entries are IP-literal strings (port 53) or `(ip, port)` tuples. `None` → parsed once from OS resolver config (`/etc/resolv.conf` on Unix, platform equivalent on Windows) at construction time. |
| `timeout` | `5.0` | Per-attempt timeout in seconds (not cumulative across retries). Each attempt's timeout covers connection-pool acquisition, send, and response wait — a query's worst-case wall time is therefore `(retries + 1) * timeout` plus any rate-limiter wait. |
| `retries` | `2` | Number of retry attempts after the first failed attempt. Only `DnsTimeoutError` and transient `NetworkError` failures are retried; `ConnectionPoolExhausted` and `ProtocolError` are never retried. Each attempt (including retries) consumes its own rate-limiter token. When the resolver has multiple nameservers and the query does not pin one, each retry advances to the next nameserver in the list (see §9). |
| `rate_limit` | `None` | Global queries-per-second cap across *all* nameservers/protocols. `None` = unlimited. |
| `burst` | `None` | Token-bucket burst size (int). Only meaningful when `rate_limit` is set. Defaults to `1` when unset, which disables bursting entirely: calls are strictly paced `1/rate_limit` seconds apart, with no credit accumulated from idle time. Pass an explicit value \> 1 to allow that many queries through immediately after an idle period (classic token-bucket burst). |
| `pool_size` | `100` | Maximum number of concurrent pooled connections, summed across *all* `(nameserver, protocol)` keys (global cap, not per-nameserver). |
| `idle_timeout` | `60.0` | Seconds a pooled connection may sit idle before being evicted. |
| `concurrency` | `1000` | Maximum number of in-flight queries. A query counts as in-flight from submission until its `Result` is consumed by the caller (yielded by the iterator or delivered to `on_result`) — the output channel is bounded by the same budget, so a slow consumer applies backpressure all the way back to the input side and total buffered results stay bounded. Submitting a new query blocks (GIL released) once this many are in flight. Independent of `pool_size`. |
| `response_format` | `"message"` | `"message"` → results carry `dns.message.Message` objects. `"dict"` → results carry a nested dict (see §5.7). |
| `blacklist_after` | `5` | Number of *consecutive* failed attempts (timeout or network error) to a given nameserver before it is blacklisted. Counted per attempt, so retries count individually. `None` or `0` disables lame-server detection. See §9. |
| `blacklist_duration` | `30.0` | Seconds a blacklisted nameserver stays blacklisted before queries may be sent to it again. |
| `worker_threads` | `None` | Number of OS threads for the internal tokio runtime. `None` → number of CPUs. |

`Resolver` supports use as a context manager (`with presolv.Resolver(...) as r:`) and an explicit `close()` method; both shut down the internal tokio runtime and release pooled connections. Garbage collection also triggers cleanup as a safety net, but explicit `close()`/context-manager use is recommended.

`Resolver` is thread-safe. Multiple concurrent `resolve()` / `resolve_stream()` calls on the same instance are allowed; they share the resolver's global rate limiter, connection pool, and `concurrency` budget. `Result.index` is scoped per call (position within that call's input iterable), not globally.

### 5.2 `Query`

Per-query parameters are passed as a `Query` object rather than a positional tuple, so call sites are self-documenting and don't depend on argument order or position. A `Query` can be built from a full `dns.message.Message`, or more conveniently from a `qname`/`rdtype` pair (internally turned into a message via `dns.message.make_query`):

```python
@dataclass(frozen=True)
class Query:
    message: dns.message.Message | None = None
    qname: str | None = None
    rdtype: str | int = "A"
    nameserver: str | None = None
    port: int | None = None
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
```

- `message`: a pre-built `dns.message.Message` (e.g. from `dns.message.make_query`, or a non-query message such as an update). Mutually exclusive with `qname`. When provided, it is used as-is — none of the flag fields below are applied. Presolv's engine only reads/rewrites the 2-byte DNS message ID for in-flight correlation (§6) and is otherwise opcode-agnostic, so `dns.update.Update` (DDNS, RFC 2136) and any other non-`QUERY` opcode message round-trip transparently — construct it with `dnspython` and pass it as `message`. Note: with `response_format="dict"`, the dict's section keys are always named `question`/`answer`/`authority`/`additional` (query terminology) even for an `UPDATE` response, where RFC 2136 calls those sections `zone`/`prerequisite`/`update`/`additional`; the record contents are correct, only the key names follow query naming.
- `qname`: the query name as a string (e.g. `"example.com"`), used together with `rdtype` to build a simple query internally. Mutually exclusive with `message`.
- `port`: target nameserver port. `None` (default) uses port 53. Must be in `1..65535`, else `ValueError`.
- `rdtype`: record type for the `qname` shorthand, as a string or int (e.g. `"A"`, `"AAAA"`, `"MX"`). Defaults to `"A"`. Ignored when `message` is provided.
- `nameserver`: target nameserver address as a bare IPv4 or IPv6 literal (e.g. `"8.8.8.8"`, `"2001:4860:4860::8888"`), validated with `ipaddress.ip_address` at construction — `"ip:port"` strings, bracketed IPv6, and hostnames raise `ValueError`; the port goes in the separate `port` field. `None` (default) falls back to the `Resolver`'s configured `nameservers` (selection policy in §9).
- `protocol`: one of `"udp"` (default) or `"tcp"` (see §8). An unsupported value raises `ValueError` at `Query` construction time — invalid protocols never reach the engine.
- `recursion_desired`: sets or clears the `RD` header bit. Defaults to `True` (recursion requested), matching `dns.message.make_query`'s default. Ignored when `message` is provided.
- `checking_disabled`: sets the `CD` (Checking Disabled) header bit, asking the server to skip DNSSEC validation. Defaults to `False`. Ignored when `message` is provided.
- `dnssec_ok`: attaches an EDNS OPT record with the `DO` bit set, requesting DNSSEC records in the response (equivalent to `dns.message.make_query(..., want_dnssec=True)`). Defaults to `False`. Ignored when `message` is provided.
- `flags`: additional raw header flag bits (e.g. `dns.flags.AD`) OR'd onto the generated message, for less common flags not exposed as a dedicated field above. Applied *before* the dedicated flag fields, so `recursion_desired` / `checking_disabled` always take precedence over bits in `flags`. Defaults to `0`. Ignored when `message` is provided.
- `metadata`: caller-supplied dictionary for distributed correlation, e.g.
  `{"probe_id": "probe-001", "context": {"region": "west"}}`. Defaults to an
  independent empty dictionary. Keys must be strings at every depth; values
  may be `None`, booleans, integers, finite floats, strings, lists, and further
  string-keyed dictionaries. Unsupported types/non-string keys raise
  `TypeError`; cycles/non-finite floats raise `ValueError`. No lossy coercion is
  performed. Nesting is limited to 128 containers including the root dictionary;
  exceeding this limit raises `ValueError`. Construction validates and deeply
  copies metadata, including nested containers. Submission revalidates and takes an owned snapshot, so
  later mutation of either the original dictionary or a submitted Query
  cannot change an in-flight request's correlation data. Repeated Query use
  and different results do not share metadata containers. Bare Messages
  receive empty metadata.

`JSONValue` and `Metadata` are public typing aliases:
`JSONValue = None | bool | int | float | str | list[JSONValue] | dict[str, JSONValue]`
and `Metadata = dict[str, JSONValue]` (implemented using Python 3.9-compatible
typing syntax). `snapshot_metadata` above denotes the validation/copy helper.

After construction, `query.message` is always a resolved `dns.message.Message` regardless of which constructor form was used — the engine only ever serializes `query.message`.

```python
# Full control via a pre-built Message
presolv.Query(dns.message.make_query("example.com", "A"), nameserver="8.8.8.8", protocol="tcp")

# Shorthand via qname/rdtype -- equivalent to the above for the message itself
presolv.Query(qname="example.com", rdtype="A", nameserver="8.8.8.8", protocol="tcp")

# Shorthand with configurable flags: no recursion, request DNSSEC records
presolv.Query(qname="example.com", rdtype="A", recursion_desired=False, dnssec_ok=True)
```

For convenience, a bare `dns.message.Message` is also accepted anywhere a `Query` is expected — it is equivalent to `Query(message)`, i.e. the resolver's default nameserver(s) over UDP:

```python
resolver.resolve([dns.message.make_query("example.com", "A")])
# equivalent to
resolver.resolve([presolv.Query(dns.message.make_query("example.com", "A"))])
```

### 5.3 `resolve`

```python
def resolve(
    self,
    queries: Iterable[Query | dns.message.Message],
) -> Iterator[Result]: ...
```

- Each input item is a `Query` (or a bare `Message`, treated as `Query(message)`) — see §5.2.
- `queries` may be a `list`, a generator, or any iterable — including a generator that pulls from a queue or a broker consumer. Presolv does not materialize it eagerly; it is drained incrementally, bounded by `concurrency`.
- The input iterable is drained by a **dedicated feeder thread** spawned by the Python shim, not by the result iterator's `__next__`. This decouples input from output: a source that blocks (e.g. a broker consumer waiting on an empty topic) never delays delivery of already-completed results. Exceptions raised by the source iterable are re-raised from the result iterator's `__next__` after all already-submitted queries have been drained.
- Results are yielded in **completion order**, not input order, to maximize throughput. Each `Result` carries an `index` matching the input item's position and the submitted `metadata`. Use metadata probe IDs for correlation across distributed services and resolver calls, where indices alone are not unique.
- Iteration ends (`StopIteration`) once `queries` is exhausted and all submitted queries have produced a result.
- Abandoning the iterator early (e.g. `break`, or dropping it) stops the feeder thread, cancels in-flight queries best-effort, and releases their `concurrency` slots.

### 5.4 `resolve_stream`

```python
def resolve_stream(
    self,
    source: Iterable[Query | dns.message.Message],
    on_result: Callable[[Result], None],
    on_error: Callable[[Exception], None] | None = None,
) -> None: ...
```

- A blocking, callback-driven variant of `resolve`, built on the same engine. Intended for broker consume-loops where the caller wants to perform an action (e.g. commit a Kafka offset, `ack` a RabbitMQ message) immediately after each result is available, rather than pulling from an iterator.
- `on_result` is invoked once per completed query, in completion order, with the corresponding `Result`.
- `source` is drained by the same dedicated feeder thread mechanism as `resolve` (see §5.3).
- `on_error`, if provided, is invoked for engine-level errors that are not tied to a specific query (e.g. unexpected internal failures) **and for failures raised by iterating or validating `source` itself** (otherwise such failures propagate), after which draining stops. Per-query failures always reach `on_result` with status, error, and metadata. Source exceptions, even those using a PresolvError subclass, are not per-query results. If `on_result` itself raises, the exception propagates, draining stops, and in-flight queries are cancelled best-effort.
- Presolv ships no broker-specific code for this method — see §11 for usage patterns.

### 5.5 `Result`

```python
@dataclass(frozen=True)
class Result:
    response: dns.message.Message | dict | None
    error: PresolvError | None
    nameserver: str
    protocol: str
    rtt_ms: float
    index: int
    metadata: Metadata

    @property
    def status(self) -> ResultStatus: ...
```

- `rtt_ms`: round-trip time of the **final attempt only** (not cumulative across retries), in milliseconds.
- `nameserver` / `protocol`: the nameserver and protocol actually used for the final attempt.
- Exactly one of `response` / `error` is non-`None` (unless the response itself encodes a DNS-level failure such as `SERVFAIL`, which is still a valid `response`, not an `error` — see §10).
- `metadata`: an owned copy of the submitted JSON dictionary on both success
  and failure, including failures before any network attempt.
- `status`: derived, read-only `ResultStatus` (`class ResultStatus(str, Enum)`,
  compatible with Python 3.9). Its stable values and error mappings are:

| Enum member | String value | Error |
|---|---|---|
| `SUCCESS` | `success` | `None` |
| `TIMEOUT` | `timeout` | `DnsTimeoutError` |
| `NETWORK` | `network` | `NetworkError` |
| `PROTOCOL` | `protocol` | `ProtocolError` |
| `POOL_EXHAUSTED` | `pool_exhausted` | `ConnectionPoolExhausted` |
| `LAME` | `lame` | `LameServerError` |

Status classifies the final outcome, not intermediate attempts: successful
failover is `success`; initial blacklisting is `lame`. If a real attempt fails
and subsequent selection finds only blacklisted servers, the last real
failure is preserved. Python response-conversion errors are `protocol`.
Valid DNS responses, including NXDOMAIN and SERVFAIL, are `success`.

The enum itself serializes as its string value with `json.dumps`; use
`result.status.value` for explicit string access. Future releases may add
categories; consumers must explicitly handle unrecognized status strings.
Unknown native error kinds raise an explicit boundary error rather than being
silently treated as success or an unrelated category.

Migration: `raise_on_error` has been removed from `Resolver`. All completed
per-query outcomes are returned as results. The typed error objects below are
retained for inspecting `result.error`; source/validation, callback, and
engine-level exceptions remain exceptions. `response_format` still controls
only `result.response`, not a serialized whole-result envelope.

### 5.6 Exceptions (`presolv.errors`)

```python
class PresolvError(Exception): ...
class DnsTimeoutError(PresolvError): ...
class NetworkError(PresolvError): ...
class ProtocolError(PresolvError): ...
class ConnectionPoolExhausted(PresolvError): ...
class LameServerError(PresolvError): ...
```

All inherit from `PresolvError` and carry an `index` attribute identifying the failed query. Semantics:

- `DnsTimeoutError`: no response within `timeout` after all retries.
- `NetworkError`: transport-level failure (connection refused, unreachable, socket error).
- `ProtocolError`: the server responded, but the response is malformed, truncated at the wire level, or otherwise unparseable as DNS. (Invalid `protocol` strings are *not* a `ProtocolError` — they raise `ValueError` at `Query` construction, see §5.2.)
- `ConnectionPoolExhausted`: no pooled connection could be obtained within the attempt's `timeout`.
- `LameServerError`: the query's target nameserver (pinned, or all resolver defaults) is currently blacklisted (§9); no network attempt was made. Carries the blacklisted nameserver(s) and the earliest expiry time (`exc.retry_at`, epoch seconds).

See §10 for the full failure-mode matrix.

### 5.7 The `dict` response format

With `response_format="dict"`, `Result.response` is a plain nested dictionary built in the Python shim (`_convert.py`) from the parsed `dns.message.Message`. It contains only built-in types (`dict`, `list`, `str`, `int`, `None`), so it is directly JSON-serializable — the intended use case is publishing results downstream (e.g. back onto a broker) without consumers needing `dnspython` objects.

```python
{
    "id": 12345,                      # DNS message ID (int)
    "opcode": "QUERY",                # opcode name (str)
    "rcode": "NOERROR",               # response code name, e.g. "NXDOMAIN", "SERVFAIL" (str)
    "flags": ["QR", "RD", "RA"],      # set header flags as a list of names (list[str])
    "question": [                     # question section (usually one entry)
        {"name": "example.com.", "type": "A", "class": "IN"}
    ],
    "answer": [                       # answer section; one entry per rdata (RRsets flattened)
        {
            "name": "example.com.",   # owner name, absolute form with trailing dot (str)
            "type": "A",              # record type mnemonic, or "TYPE<n>" for unknown types (str)
            "class": "IN",            # record class (str)
            "ttl": 300,               # TTL in seconds (int)
            "data": "93.184.216.34",  # rdata in dnspython presentation format, rdata.to_text() (str)
        },
    ],
    "authority": [],                  # same entry shape as "answer"
    "additional": [],                 # same entry shape as "answer"; the OPT pseudo-record is
                                      # excluded here and surfaced via "edns" instead
    "edns": {                         # None if the response carries no EDNS OPT record
        "version": 0,                 # EDNS version (int)
        "flags": ["DO"],              # EDNS flag names (list[str])
        "payload": 1232,              # advertised UDP payload size (int)
        "options": [                  # raw EDNS options; empty list if none
            {"code": 10, "data": "<hex>"} # option code (int) + option payload as hex (str)
        ],
    },
}
```

Conventions:

- All names are absolute (trailing dot), as produced by `dnspython`'s `to_text()`.
- Record `data` is the `dnspython` presentation-format string (`rdata.to_text()`); presolv does not define per-rdtype structured fields in v1. Callers needing typed access should use `response_format="message"`.
- RRsets are flattened: one list entry per rdata, each repeating `name`/`type`/`class`/`ttl`.
- Record types/classes/opcodes/rcodes unknown to `dnspython` use its generic mnemonics (e.g. `"TYPE65535"`).
- The dict is a one-way projection: presolv provides no dict → `Message` conversion. The key set above is the v1 contract — additions are allowed in minor versions, removals/renames are not.

## 6. Core engine behavior

- One tokio multi-thread `Runtime` is created per `Resolver` instance (thread count = `worker_threads` or CPU count), and torn down on `close()` / context-manager exit / garbage collection.
- A dedicated feeder thread in the Python shim drains the input iterable: each `Query` (or bare `Message`) is serialized to wire bytes (`message.to_wire()`) and submitted into the native engine, gated by a `concurrency` semaphore. A permit is acquired on submission and released only when the corresponding `Result` is consumed by the caller, so both the input side and the output channel are bounded by `concurrency` — a slow consumer backpressures the feeder, and total buffered results never exceed `concurrency`. Once the budget is exhausted, submission blocks (with the GIL released) until a slot frees up.
- Per-query lifecycle inside the Rust core (steps 2–4 constitute one *attempt*, bounded by `timeout`; rate-limiter wait in step 1 is *not* counted against `timeout`):
  1. Acquire a permit from the global rate limiter (blocks if `rate_limit` is set and exhausted; each attempt, including retries, consumes one token).
  2. Acquire or open a pooled connection for the `(nameserver, protocol)` key. Pool acquisition counts against the attempt's `timeout`; if no connection is obtained in time, the query fails with `ConnectionPoolExhausted` (not retried).
  3. Send the wire bytes asynchronously over the pooled tokio UDP/TCP connection (RFC 1035 two-byte length framing on TCP).
  4. Await the response within the remainder of the attempt's `timeout`.
  5. On timeout or transient network error, retry up to `retries` times; when using resolver-default nameservers, each retry advances to the next non-blacklisted nameserver in the list (§9). `ConnectionPoolExhausted`, `ProtocolError`, and `LameServerError` are never retried.
  5b. After each attempt, the target nameserver's health state is updated: success resets its consecutive-failure counter; a timeout or network error increments it and may trigger blacklisting (§9).
  6. Push a `QueryResult` (wire bytes on success, or a structured error) onto the bounded output channel, tagged with the original `index`.
- The Python-facing result iterator's `__next__` blocks (GIL released) on receiving from the output channel, and converts the wire bytes back to a `Message`/`dict` in Python before returning.

**Response correlation & message-ID rewriting:**

- Pooled connections (UDP sockets and TCP streams alike) are shared by many concurrent queries, so responses must be demultiplexed. The engine correlates responses to queries by the 16-bit DNS message ID.
- To make this collision-proof, the Rust core **rewrites** each outgoing query's message ID to an engine-generated value that is unique among in-flight queries on that `(nameserver, protocol)` connection, and keeps an `engine-id → original-id` map (the engine's outer retry/correlation layer tracks `index` separately). When the response arrives, the engine restores the original ID in the response wire bytes before handing them back to Python.
- This is fully transparent to callers: `Result.response.id` always equals the ID of the submitted query message. It also makes duplicate caller-supplied IDs (including ID `0`, or many identical pre-built messages) safe — no serialization or failure on ID collision.
- A response whose ID matches no in-flight query on that connection is discarded (and counts as no response — the query eventually times out). A response ≥ 2 bytes but shorter than the 12-byte DNS header whose ID *does* match an in-flight query yields `ProtocolError`; the Rust core performs no other wire validation beyond the ID.
- **Security trade-off (documented, accepted for v1):** pooled, long-lived UDP sockets mean a fixed source port per `(nameserver, protocol)` key, so off-path spoofing resistance rests on message-ID randomness alone — weaker than per-query ephemeral source ports. Presolv targets bulk resolution against operator-chosen/trusted resolvers; it is not hardened for resolving over hostile networks. This caveat belongs in user-facing docs.

## 7. Rate limiting & connection pooling

- **Rate limiter**: a single token bucket shared across all queries, regardless of target nameserver or protocol. Configured via `rate_limit` (queries/sec) and `burst`. `rate_limit=None` means unlimited. `burst` defaults to `1` (strict pacing, no burst); set it explicitly to allow bursts after idle periods.
- **Connection pool**: a single pool whose *total* size across all `(nameserver, protocol)` keys is capped by `pool_size`. Idle connections are evicted after `idle_timeout` seconds. When the pool is at capacity and a connection for a *new* key is needed, the least-recently-used **idle** connection (any key) is evicted to make room; if no connection is idle, the request queues. Queued requests are bounded by the attempt's `timeout`; if a connection cannot be obtained within it, the query fails with `ConnectionPoolExhausted` (not retried).
- This is a deliberate **v1 scope decision**: rate limiting and pooling are *not* partitioned per nameserver or protocol. A workload hitting many different nameservers shares one global budget. Per-nameserver/per-protocol granularity is a natural v2 extension (see §14) but is out of scope for this spec.

## 8. Protocol support

- Supported in v1: `"udp"` and `"tcp"`, on tokio sockets. Default port 53 for both. UDP sockets are sized with a generous `SO_RCVBUF`/`SO_SNDBUF` (4MiB) — many concurrent queries multiplex over one pooled socket, and default OS buffer sizes (commonly ~208KB) can silently drop datagrams under burst load well within normal operating concurrency.
- `"tls"` (DNS-over-TLS / DoT) and `"https"` (DNS-over-HTTPS) are explicitly **out of scope for v1** due to the added complexity of certificate handling (server-name verification, CA configuration) and, for DoH, an HTTP client stack; both are documented as candidate future extensions (§14).
- An unsupported protocol string raises `ValueError` at `Query` construction time (§5.2); it never reaches the engine.
- **UDP truncation (TC bit)**: v1 performs **no automatic TCP fallback**. A truncated response is returned as-is (a valid `Result.response` with the TC flag set); the caller may inspect the flag and resubmit the query with `protocol="tcp"`.

## 9. System resolver default

When `Resolver(nameservers=None)`, the OS system resolver configuration is read exactly once, at construction time (not per query), using `hickory-resolver`'s `system_conf` support (`/etc/resolv.conf` on Unix; the platform-native equivalent on Windows). The resolved nameserver list is cached on the `Resolver` instance for its lifetime.

**Nameserver selection policy** (applies whenever a `Query` does not pin a `nameserver`):

- The initial attempt for each query picks the next nameserver from the resolver's list in round-robin order (shared counter across the `Resolver` instance).
- Each retry advances to the next nameserver in the list (wrapping around), so transient failures of one server fail over to the others.
- Queries that pin a `nameserver` always use it for every attempt.
- `Result.nameserver` reports the nameserver used by the final attempt.
- Blacklisted nameservers (see below) are skipped by both the round-robin pick and retry failover.

**Lame-server detection & blacklisting** (enabled unless `blacklist_after` is `None`/`0`):

- The Rust core keeps per-nameserver health state, keyed by normalized `ip:port`, shared across all queries and all `resolve()`/`resolve_stream()` calls on the `Resolver` instance.
- Only `DnsTimeoutError` and `NetworkError` attempt outcomes count as failures. `ProtocolError`, `ConnectionPoolExhausted`, and DNS-level RCODEs (`SERVFAIL` etc.) do **not** count — a server that answers, even badly, is not lame.
- A successful response resets that nameserver's consecutive-failure counter to zero.
- Once the counter reaches `blacklist_after`, the nameserver is blacklisted for `blacklist_duration` seconds. On expiry the counter is reset to zero and the server is eligible again (no probing/half-open state in v1).
- While blacklisted, **no queries are sent to that nameserver**:
  - A `Query` that pins a blacklisted nameserver fails fast with `LameServerError` (no network attempt, no retries; delivered via `Result.error` with status `lame` and metadata).
  - If **all** resolver-default nameservers are blacklisted, queries relying on the defaults likewise fail fast with `LameServerError`.
  - Fail-fast `LameServerError` results consume **no** rate-limiter token and no pooled connection.
  - `LameServerError` failures do not themselves modify health state.
- **Caveat for bulk workloads:** this fail-fast policy is strict by design — if every default nameserver goes dark, all queries submitted during the `blacklist_duration` window fail immediately with `LameServerError` (a mass-failure burst) rather than queueing. Callers should expect this and resubmit after `exc.retry_at`, or disable blacklisting (`blacklist_after=None`) if they prefer slow timeouts over fast failures.
- Health state is in-memory only, per `Resolver` instance; it is not persisted and is dropped on `close()`.

## 10. Error handling matrix

| Case | Error type | Behavior | Status |
|---|---|---|---|
| No response within `timeout` (after retries) | `DnsTimeoutError` | `Result.error` set, `Result.response` is `None` | `timeout` |
| Connection refused / unreachable nameserver, or no nameservers configured | `NetworkError` | `Result.error` set | `network` |
| Connection pool saturated beyond `timeout` | `ConnectionPoolExhausted` (not retried) | `Result.error` set | `pool_exhausted` |
| Unsupported `protocol` string or invalid metadata | `ValueError` / `TypeError` at validation (§5.2) | raised, never becomes a DNS result | — |
| Malformed/unparseable wire response from server | `ProtocolError` (not retried) | `Result.error` set | `protocol` |
| Target nameserver blacklisted (pinned, or all defaults blacklisted) | `LameServerError` (not retried, no network attempt) | `Result.error` set | `lame` |
| UDP response with TC (truncated) flag set | — (not an error) | `Result.response` with TC set; no automatic TCP fallback (§8) | `success` |
| Valid DNS response with `NXDOMAIN` / `SERVFAIL` / other RCODE | — (not an error) | `Result.response` with RCODE set; `Result.error` is `None` | `success` |

## 11. Message broker usage patterns (generic, non-prescriptive)

Presolv has **no dependency on Kafka, RabbitMQ, or any other broker client library**, and ships no broker-specific adapter classes. The following patterns show how to compose presolv with any broker using its own client library.

**Pull model** (works with `resolve`):

```python
import presolv
import dns.message

def from_kafka(consumer):
    for msg in consumer:
        query = dns.message.from_wire(msg.value())
        yield presolv.Query(query, nameserver="8.8.8.8", protocol="udp")

resolver = presolv.Resolver(rate_limit=500)
for result in resolver.resolve(from_kafka(consumer)):
    handle(result)
    consumer.commit()  # ack after processing
```

**Push model** (works with `resolve_stream`, useful when offset/ack must happen exactly when a result is produced):

```python
def handle_result(result: presolv.Result) -> None:
    publish_downstream(result)
    channel.basic_ack(delivery_tag=...)

resolver.resolve_stream(from_rabbitmq(consumer), on_result=handle_result)
```

## 12. Packaging & build

- Built with [maturin](https://www.maturin.rs/) (`[tool.maturin]` in `pyproject.toml`); `requires-python >= 3.9`; abi3 wheels for forward binary compatibility across Python minor versions.
- Local development: `maturin develop`.
- CI release wheels: maturin + `cibuildwheel` across Linux/macOS/Windows targets.
  Pushing a `v*` tag runs `.github/workflows/wheels.yml`; after all wheel builds
  and their tests succeed, a separate Linux job publishes the collected wheels
  to PyPI using Trusted Publishing (OIDC). Only that job receives
  `id-token: write` and uses the `pypi` GitHub environment. Configure PyPI's
  trusted publisher with owner `inabox099`, repository `presolv`, workflow
  `wheels.yml`, and environment `pypi` before pushing a release tag. See the
  README's publishing section for setup and release instructions.

## 13. Testing strategy

- **Rust**: `cargo test` unit tests for `rate_limiter`, `pool`, `health` (failure counting, blacklist expiry, reset-on-success), message-ID rewriting/correlation (duplicate caller IDs, unknown-ID discard), and `transport`, run against a local mock UDP/TCP DNS responder.
- **Python**: `pytest` suite under `python/tests/` covering `Resolver.resolve` / `resolve_stream` against the same mock nameserver fixture, `response_format` conversion correctness (`message` vs `dict`), explicit result statuses and metadata snapshots across success/failure paths, lame-server blacklisting end-to-end (unresponsive mock server → `LameServerError` → recovery after `blacklist_duration`), and backpressure behavior under the `concurrency` bound.
- **Integration tests**: end-to-end tests that simulate real-world usage patterns including high query volumes, mixed transport protocols, and broker-based streaming scenarios.

## 14. Non-goals / explicitly out of scope (v1)

- DNS-over-TLS (DoT) and DNS-over-HTTPS (DoH) transports.
- Automatic TCP fallback on truncated (TC) UDP responses.
- DNSSEC validation.
- A response caching layer.
- An asyncio-native Python API (`async def` / `async for`); v1 exposes a synchronous iterator only, backed internally by tokio.
- Per-nameserver or per-protocol rate limiting / connection pooling granularity (v1 is global-only).
- Built-in Kafka/RabbitMQ adapter classes or optional extras (`presolv[kafka]`, etc.).

These are documented here explicitly so they are understood as deliberate scope cuts for this version, not oversights, and to guide future spec revisions (v2).

## 15. Example

```python
import presolv
import dns.message

resolver = presolv.Resolver(rate_limit=200, pool_size=50, concurrency=500)

queries = [
    presolv.Query(dns.message.make_query("example.com", "A"), nameserver="8.8.8.8", protocol="tcp"),
    presolv.Query(dns.message.make_query("example.org", "AAAA"), nameserver="1.1.1.1"),
]

results = []
for result in resolver.resolve(queries):
    if result.error is not None:
        print(f"query {result.index} failed: {result.error}")
    else:
        results.append(result.response)

resolver.close()
```
