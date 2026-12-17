# Block Manager Parity Check v5.0.0

A Python 3.10+ read-only diagnostic for two Acki Nacki Block Manager
GraphQL APIs. Give it two different endpoints on the **same network**.
The network label is operator-supplied; this tool does not verify it.

    python3 parity.py --network shellnet \
      --a https://first.example/graphql --b https://second.example/graphql \
      --start 1796436970 --end 1796436975 --samples 2 --interval 3

The script reads each finalizedTimestamp, then compares fully paginated
metadata for the same fixed time range, keyed by block hash. It does not
compare global seq_no, which is not a chain-wide ordering for a network
with split/merge threads. It compares block inventory, chain_order and
transaction counts only. Consult the
[official Block Manager pagination guide](https://dev.ackinacki.com/graphql/graphql-api-examples/retrieve-all-blocks-transactions-events).

| Result | Meaning |
| --- | --- |
| match | The sampled inventory and compared fields match. |
| caught_up_and_matched | At least one reported watermark was behind; the last sample matched after coverage caught up. |
| matched_on_retry | The last observation matched after an earlier inconclusive difference in sampled results. |
| indexer_behind / both_behind | The stated watermark is below the requested end; no mismatch concluded. |
| unconfirmed_mismatch | One difference, or a changing difference across repeated samples. |
| persistent_mismatch | The same reported difference appeared in two consecutive covered reads with a shared block anchor. |
| inconclusive | No shared block ID, unsupported schema, bad response, page limit, network error or HTTP refusal. |

A persistent difference is evidence of a difference in the two APIs, not
proof of lost blocks, consensus failure, or which node is correct.
The API's watermark is reported by the endpoint, not independently
validated. Endpoints could share the same underlying indexer. A match is
not proof of finality or completeness.

Exit 0 for a matching result, 1 for persistent mismatch, 2 for all other
outcomes. Snapshots and reasons are printed as JSON. Each run is limited to
three samples, a 120-second window and four pages of 20 blocks per
endpoint per sample. On error or refusal the run stops without trying
alternate routes. HTTPS is supported; HTTP requires an explicit localhost
IP and port. The tool accepts no credentials, arbitrary GraphQL queries,
redirects or mutating operations.

## Capture and replay offline

Add `--capture comparison.json` to a normal comparison. It stores the
normalized watermarks, returned block metadata, and the phase of a read
failure when one occurs. The file must not already exist. It does not include
the endpoints, raw HTTP traffic, a precomputed verdict or credentials.
Block IDs in the capture may still disclose what window you monitored.

    python3 parity.py --replay comparison.json
    python3 parity.py --version

Replay makes no requests, takes no endpoint arguments, and recomputes
the same verdict and exit status. It validates bounds and measurement
shape, but does not authenticate the capture, verify that pages were
retrieved from real servers, or prove consensus or finality. Multiple
measurements in a file should not be treated as independent evidence
unless the capture process is trusted.

## Review multiple captures offline

    python3 parity.py --replay-batch first.json second.json

Recompute 1–16 capture verdicts independently and collect them in a JSON
report. The exit code is the highest individual result (2 inconclusive,
1 persistent difference, 0 match). A missing or malformed capture does
not hide other results. The batch does not pool samples, network labels
or anchor trust across files.

## Tests

    python3 -m unittest discover -s tests -v

Validated on two independent, local HTTP fixtures. No live comparison
between two public endpoints was performed.
