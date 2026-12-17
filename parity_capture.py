"""Strict offline reader for normalized Block Manager observations."""
import json
import os
import stat

from parity import (BODY_LIMIT, HEX, MAX_PAGES, ORDER, Invalid,
                    evaluate, pairs, report, require, result_exit_code, uint, validate_window)


def shape(value, keys, label):
    require(isinstance(value, dict) and value.keys() == set(keys),
            f"invalid {label} fields")


def validate_round(sample, end):
    shape(sample, ("watermarks", "blocks", "failure"), "measurement")
    bounds, blocks, failure = sample["watermarks"], sample["blocks"], sample["failure"]
    require(isinstance(bounds, dict) and isinstance(blocks, dict), "invalid measurement maps")
    for value in bounds.values():
        uint(value, "finalized timestamp")
    if failure is not None:
        shape(failure, ("phase", "side", "reason"), "failure")
        phase, side, reason = failure["phase"], failure["side"], failure["reason"]
        require(side in ("a", "b") and isinstance(reason, str) and 0 < len(reason) <= 512,
                "invalid failure detail")
        before = {"a"} if side == "b" else set()
        if phase == "watermark":
            require(bounds.keys() == before and not blocks, "inconsistent watermark failure")
        else:
            require(phase == "blocks" and bounds.keys() == {"a", "b"} and
                    all(value >= end for value in bounds.values()) and blocks.keys() == before,
                    "inconsistent blocks failure")
    else:
        require(bounds.keys() == {"a", "b"}, "missing endpoint watermark")
        expected = {"a", "b"} if all(value >= end for value in bounds.values()) else set()
        require(blocks.keys() == expected, "inconsistent inventory coverage")
    for inventory in blocks.values():
        require(isinstance(inventory, dict) and len(inventory) <= MAX_PAGES * 20,
                "invalid inventory size")
        orders = set()
        for bid, row in inventory.items():
            shape(row, ("chain_order", "tr_count"), "block")
            order = row["chain_order"]
            require(HEX.fullmatch(bid) and isinstance(order, str) and
                    ORDER.fullmatch(order) and order not in orders, "invalid block identity or order")
            orders.add(order)
            uint(row["tr_count"], "transaction count")


def load(path):
    require(path.is_file(), "capture must be a regular file")
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0))
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode), "capture must be a regular file")
        require(info.st_size <= BODY_LIMIT, "capture exceeded size limit")
        raw = stream.read(BODY_LIMIT+1)
    require(len(raw) <= BODY_LIMIT, "capture exceeded size limit")

    def invalid(_):
        raise Invalid("nonfinite JSON value")

    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid)
    shape(doc, ("schema", "network", "window", "requested_samples", "measurements"), "capture")
    require(type(doc["schema"]) is int and doc["schema"] == 1, "unsupported capture schema")
    window, samples = doc["window"], doc["measurements"]
    require(isinstance(window, list) and len(window) == 2, "invalid capture window")
    start, end = window
    validate_window(doc["network"], start, end)
    requested = uint(doc["requested_samples"], "requested sample count", 3)
    require(isinstance(samples, list) and 1 <= len(samples) <= requested, "invalid measurements count")
    rows = []
    for sample in samples:
        require(not rows or rows[-1]["status"] != "inconclusive", "unexpected measurement after stop")
        validate_round(sample, end)
        rows.append(evaluate(sample, end))
    require(len(rows) == requested or rows[-1]["status"] == "inconclusive", "missing measurements")
    return report(doc["network"], start, end, rows)

def load_batch(paths):
    require(1 <= len(paths) <= 16, "batch requires 1–16 captures")
    entries = []
    for index, path in enumerate(paths, 1):
        try:
            result = load(path)
        except (ValueError, TypeError, OSError, RecursionError) as error:
            result = {"result":"inconclusive","reason":str(error)}
        entries.append({"capture":index,"exit_code":result_exit_code(result["result"]),
                        "report":result})
    return {"schema":1,"input_mode":"offline batch; captures not authenticated or pooled",
            "captures":entries,"exit_code":max(entry["exit_code"] for entry in entries)}
