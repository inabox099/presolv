"""Example: send a DDNS UPDATE message (RFC 2136) through presolv.

presolv's engine is opcode-agnostic -- it only reads/rewrites the 2-byte DNS
message ID to correlate requests with responses (spec.md §6), so any
`dns.message.Message` built with dnspython, including `dns.update.Update`,
passes through transparently. Build the update with dnspython, hand it to
`Query`/`resolve` exactly like a regular query.

Usage:
    python examples/ddns_update.py <zone> <nameserver> [<tsig-key-name> <tsig-secret>]

e.g. a dynamic-DNS style add/delete against a server that allows unsigned
updates from your network:
    python examples/ddns_update.py example.com 192.0.2.53

or with TSIG (RFC 2845) authentication:
    python examples/ddns_update.py example.com 192.0.2.53 mykey base64secret==
"""

from __future__ import annotations

import sys

import dns.rcode
import dns.tsig
import dns.update

import presolv


def build_update(zone: str, tsig_keyname: str | None, tsig_secret: str | None) -> dns.update.Update:
    keyring = None
    if tsig_keyname and tsig_secret:
        keyring = dns.tsig.Key(tsig_keyname, tsig_secret)

    update = dns.update.Update(zone, keyring=keyring)
    # Replace any existing A record for host.<zone> with a new one...
    update.delete(f"host.{zone}", "A")
    update.add(f"host.{zone}", 300, "A", "192.0.2.1")
    # ...and remove a stale record entirely.
    update.delete(f"stale.{zone}")
    return update


def main() -> None:
    if len(sys.argv) not in (3, 5):
        print(__doc__)
        raise SystemExit(1)
    zone, nameserver = sys.argv[1], sys.argv[2]
    tsig_keyname, tsig_secret = (sys.argv[3], sys.argv[4]) if len(sys.argv) == 5 else (None, None)

    update = build_update(zone, tsig_keyname, tsig_secret)

    # DDNS updates must not be re-applied blindly on every network hiccup the
    # way idempotent queries can be; disable the engine's timeout retries and
    # handle resubmission yourself if you need it.
    resolver = presolv.Resolver(nameservers=[nameserver], retries=0, timeout=5.0)
    try:
        (result,) = list(resolver.resolve([presolv.Query(update, protocol="tcp")]))
    finally:
        resolver.close()

    if result.error is not None:
        print(f"update failed: {result.status.value}: {result.error}")
        raise SystemExit(1)

    response = result.response
    rcode = response.rcode()
    print(f"update to {zone} via {nameserver}: {dns.rcode.to_text(rcode)}")
    if rcode != dns.rcode.NOERROR:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
