#!/usr/bin/env python3
"""Compare bounded Block Manager GraphQL snapshots without network transactions."""
import argparse
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

VERSION = "3.0.0"
FINALIZED = "query { blockchain { finalizedTimestamp } }"
PAGE = """query($after:String){ blockchain { blocks(
master_seq_no_range:{start:%d,end:%d}, first:20, after:$after
){ edges { cursor node { id tr_count chain_order } }
pageInfo { endCursor hasNextPage } } } }"""
LABEL = re.compile(r"[a-z0-9][a-z0-9_.-]{0,62}")
HEX = re.compile(r"[0-9a-f]{64}")
ORDER = re.compile(r"[0-9a-f]{1,256}")
MAX_PAGES = 4
BODY_LIMIT = 1024*1024
SCOPE = "reported Block Manager metadata for a bounded window, not a consensus or finality proof"


class Invalid(ValueError):
    pass


class Unavailable(RuntimeError):
    pass


def require(ok, message):
    if not ok:
        raise Invalid(message)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def pairs(rows):
    result = {}
    for key, value in rows:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def uint(value, label, top=4294967295):
    require(type(value) is int and 0 <= value <= top, f"invalid {label}")
    return value


def endpoint(raw):
    require(isinstance(raw, str) and len(raw) <= 512 and raw.isascii()
            and all(32 < ord(c) < 127 for c in raw), "invalid endpoint")
    u = urllib.parse.urlsplit(raw)
    require(u.hostname and not u.username and u.password is None and u.path == "/graphql"
            and not u.query and not u.fragment and u.scheme in ("https", "http"), "expected clean /graphql endpoint")
    if u.scheme == "http":
        try:
            require(ipaddress.ip_address(u.hostname).is_loopback and u.port, "HTTP must target a loopback literal")
        except ValueError as exc:
            raise Invalid("HTTP must target a loopback literal with a port") from exc
    else:
        require(u.port in (None, 443), "HTTPS uses the standard port")
    return (u.scheme, u.hostname.lower(), u.port or 443, u.path)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def query(url, statement, variables=None):
    handlers = [NoRedirect()]
    if urllib.parse.urlsplit(url).scheme == "http":
        handlers.append(urllib.request.ProxyHandler({}))
    client = urllib.request.build_opener(*handlers)
    raw = canonical({"query": statement, "variables": variables or {}}).encode()
    req = urllib.request.Request(url, data=raw, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with client.open(req, timeout=7) as res:
            body = res.read(BODY_LIMIT+1)
    except urllib.error.HTTPError as error:
        raise Unavailable(f"HTTP {error.code}") from error
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        raise Unavailable("connection failed or timed out") from error
    require(len(body) <= BODY_LIMIT, "response exceeded size limit")
    def invalid(_):
        raise Invalid("nonfinite JSON value")
    obj = json.loads(body, object_pairs_hook=pairs, parse_constant=invalid)
    require(isinstance(obj, dict) and not obj.get("errors"), "unsupported schema or GraphQL errors")
    result = obj["data"]["blockchain"]
    require(isinstance(result, dict), "blockchain object missing")
    return result


def watermark(url):
    return uint(query(url, FINALIZED)["finalizedTimestamp"], "finalized timestamp")


def fetch_window(url, start, end):
    rows = {}
    after = None
    for _ in range(MAX_PAGES):
        page = query(url, PAGE % (start,end), {"after": after})["blocks"]
        edges, info = page["edges"], page["pageInfo"]
        require(type(info["hasNextPage"]) is bool and isinstance(edges, list) and len(edges) <= 20,
                "invalid page response")
        prior = after
        for edge in edges:
            node = edge["node"]
            bid = node["id"]
            order = node["chain_order"]
            require(isinstance(bid, str) and HEX.fullmatch(bid) and bid not in rows,
                    "invalid or duplicated block hash")
            require(isinstance(order, str) and ORDER.fullmatch(order) and edge["cursor"] == order
                    and (after is None or order > after), "invalid or nonadvancing chain order")
            rows[bid] = {"tr_count": uint(node["tr_count"], "transaction count"), "chain_order": order}
            after = order
        if not info["hasNextPage"]:
            return rows
        require(after != prior and after == info["endCursor"], "pagination cursor did not advance")
    raise Invalid("window exceeded 4 pages; compare a narrower time range")


def measure(a, b, start, end):
    bounds, samples = {}, {}
    for side, url in (("a", a), ("b", b)):
        try:
            bounds[side] = watermark(url)
        except (Unavailable, ValueError, KeyError, TypeError) as error:
            return {"watermarks": bounds, "blocks": samples,
                    "failure": {"phase": "watermark", "side": side, "reason": str(error)[:512]}}
    if all(ts >= end for ts in bounds.values()):
        for side, url in (("a", a), ("b", b)):
            try:
                samples[side] = fetch_window(url, start, end)
            except (Unavailable, ValueError, KeyError, TypeError) as error:
                return {"watermarks": bounds, "blocks": samples,
                        "failure": {"phase": "blocks", "side": side, "reason": str(error)[:512]}}
    return {"watermarks": bounds, "blocks": samples, "failure": None}


def observe(a, b, start, end):
    return evaluate(measure(a, b, start, end), end)


def evaluate(sample, end):
    bounds = sample["watermarks"]
    if sample["failure"]:
        failure = sample["failure"]
        return {"status": "inconclusive", "side": failure["side"], "reason": failure["reason"],
                "watermarks": bounds}
    behind = [side for side in ("a", "b") if bounds[side] < end]
    if behind:
        return {"status": "both_behind" if len(behind)==2 else "indexer_behind",
                "below_window_end": behind, "watermarks": bounds}
    samples = sample["blocks"]
    left, right = samples["a"], samples["b"]
    shared = sorted(set(left) & set(right))
    base = {"watermarks": bounds, "counts": {"a": len(left), "b": len(right), "shared":len(shared)}}
    if not shared:
        return {**base, "status": "inconclusive",
                "reason": "no shared block IDs to anchor comparison; check the network and window"}
    diff = {"only_a": sorted(set(left)-set(right)), "only_b": sorted(set(right)-set(left)),
            "changed_shared": [{"id": x, "a":left[x], "b":right[x]} for x in shared if left[x]!=right[x]]}
    if not any(diff.values()):
        return {**base,"status":"match"}
    return {**base,"status":"mismatch","differences":diff,
            "difference_sha256":hashlib.sha256(canonical(diff).encode()).hexdigest()}


def decide(observations):
    states = [x["status"] for x in observations]
    last = observations[-1]
    if last["status"] == "match":
        if any(s in ("indexer_behind", "both_behind") for s in states[:-1]):
            return "caught_up_and_matched"
        return "match" if all(s == "match" for s in states) else "matched_on_retry"
    if last["status"] == "mismatch":
        # Same exact difference, on consecutive, independently sampled reads.
        if len(observations) >= 2 and last.get("difference_sha256") == observations[-2].get("difference_sha256"):
            return "persistent_mismatch"
        return "unconfirmed_mismatch"
    return last["status"]


def validate_window(net, start, end):
    require(isinstance(net,str) and LABEL.fullmatch(net), "invalid network label")
    uint(start, "window start")
    uint(end, "window end")
    require(start < end <= start+120, "window duration must be 1–120 seconds")


def report(net, start, end, reports):
    return {"scope":SCOPE,"reported_network_label":net,"network_identity_verified":False,
            "window":[start,end],"result":decide(reports),"observations":reports}


def run(net, a, b, start, end, samples, interval, capture=None):
    validate_window(net, start, end)
    require(endpoint(a) != endpoint(b), "two distinct endpoints required")
    require(1 <= samples <= 3 and 1 <= interval <= 30, "use 1–3 samples and a 1–30 second interval")
    reports, measurements = [], []
    for i in range(samples):
        if i:
            time.sleep(interval)
        measurement = measure(a,b,start,end)
        x = evaluate(measurement, end)
        reports.append(x)
        measurements.append(measurement)
        if x["status"] == "inconclusive":
            break
    if capture is not None:
        capture.update(schema=1, network=net, window=[start,end], requested_samples=samples,
                       measurements=measurements)
    return report(net, start, end, reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="version", version=VERSION)
    parser.add_argument("--network")
    parser.add_argument("--a")
    parser.add_argument("--b")
    parser.add_argument("--start", type=int)
    parser.add_argument("--end", type=int)
    parser.add_argument("--samples", type=int)
    parser.add_argument("--interval", type=int)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--capture", type=Path, help="save normalized inputs as a new file")
    modes.add_argument("--replay", type=Path, help="recompute verdict offline from a capture")
    modes.add_argument("--replay-batch", nargs="+", type=Path, metavar="CAPTURE",
                       help="review 1–16 capture files offline without pooling evidence")
    args = parser.parse_args()
    live = (args.network, args.a, args.b, args.start, args.end, args.samples, args.interval)
    if (args.replay or args.replay_batch) and any(value is not None for value in live):
        parser.error("offline replay cannot be combined with live input options")
    if not (args.replay or args.replay_batch) and any(value is None for value in live[:5]):
        parser.error("live comparison requires --network, --a, --b, --start and --end")
    if args.replay_batch:
        from parity_capture import load_batch
        if not 1 <= len(args.replay_batch) <= 16:
            parser.error("--replay-batch accepts 1–16 captures")
        result = load_batch(args.replay_batch)
        print(json.dumps(result, indent=2, sort_keys=True))
        return result["exit_code"]
    try:
        if args.replay:
            from parity_capture import load
            result = load(args.replay)
            result["input_mode"] = "offline replay; source provenance not authenticated"
        else:
            capture = {} if args.capture else None
            if args.capture:
                require(not args.capture.exists(), "capture requires a new file path")
            result = run(*live[:5], 2 if args.samples is None else args.samples,
                         3 if args.interval is None else args.interval, capture)
            if args.capture:
                with args.capture.open("x", encoding="utf-8") as destination:
                    destination.write(canonical(capture)+"\n")
    except (ValueError,TypeError,OSError,RecursionError) as error:
        result = {"scope":SCOPE,"result":"inconclusive","reason":str(error)}
    print(json.dumps(result, indent=2, sort_keys=True))
    status = result["result"]
    return result_exit_code(status)


def result_exit_code(status):
    return 0 if status in ("match", "matched_on_retry", "caught_up_and_matched") else 1 if status == "persistent_mismatch" else 2


if __name__ == "__main__":
    sys.exit(main())
