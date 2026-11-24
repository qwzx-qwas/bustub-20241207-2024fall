"""Read one retained P2 case and emit publication witnesses and their denominator as JSONL."""

import argparse
from bisect import bisect_left
from collections import defaultdict
import json
from pathlib import Path

from report import joined_history, records


def publication_bounds(root):
    measured = {}
    for item in records(root / "logical_history.jsonl"):
        if item["phase"] == "measure" and item["kind"] == "WRITE":
            measured[item["logical_id"]] = item
    single = {key: item for key, item in measured.items()
              if item.get("outcome") == "SUCCESS" and item["attempts"] == 1}
    witnesses = defaultdict(list)
    targets = {}
    for source, event in joined_history(root):
        if event["event"] != "return":
            continue
        write = source["kind"] == "WRITE" and event["status"] == "COMMITTED"
        status = source["kind"] in ("STATUS", "STORAGE_STATUS") and event["status"] == "OK"
        if not (write or status):
            continue
        group = (event["node_id"], event["term"])
        identity = (event["client_id"], event["request_id"]) if write else None
        witnesses[group].append((event["return_ns"], event["correlation"], event["published_applied_index"], identity))
        key = source.get("logical_id")
        if write and key in single:
            logical = single[key]
            if (identity != (logical["client_id"], logical["request_id"]) or
                    event["committed_request_id"] != logical["request_id"] or
                    event["committed_index"] != logical["committed_index"] or key in targets):
                raise ValueError(f"inconsistent single-attempt receipt for {key}")
            if event["committed_term"] == event["term"]:
                targets[key] = (group, event, identity)

    for observations in witnesses.values():
        observations.sort()
    matched = 0
    for key, (group, event, identity) in targets.items():
        observations = witnesses[group]
        # The peer return is an upper bound on when publication occurred.
        start = bisect_left(observations, (event["call_ns"],))
        stop = bisect_left(observations, (event["return_ns"],))
        for end, correlation, published, peer in observations[start:stop]:
            if peer != identity and published >= event["committed_index"]:
                yield {"logical_id": key, "client_id": identity[0], "request_id": identity[1],
                       "node": group[0], "term": group[1], "correlation": event["correlation"],
                       "committed_index": event["committed_index"], "witness_correlation": correlation,
                       "witness_published_index": published, "post_publication_lower_bound_ns": event["return_ns"] - end}
                matched += 1
                break
    yield {"case": str(root), "measured_writes": len(measured), "single_attempt_successes": len(single),
           "matched_current_term_receipts": len(targets), "with_publication_witness": matched}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", type=Path)
    for record in publication_bounds(parser.parse_args().case):
        print(json.dumps(record))
