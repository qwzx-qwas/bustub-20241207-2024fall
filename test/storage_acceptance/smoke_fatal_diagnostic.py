"""Opt-in same-binary process smoke. Never called by the qualification runner."""

import argparse
import json
import os
from pathlib import Path
import socket
import time
from unittest.mock import patch

from adapter import Adapter, SCHEMA_SQL, require_success
from runtime import Cluster, Control, Driver


def require(condition, detail):
    if not condition:
        raise AssertionError(detail)


def await_condition(condition, detail, seconds=6):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(0.02)
    raise AssertionError(detail)


def smoke(build, root, shim, port_base):
    root.mkdir()
    template = Path(__file__).resolve().parents[2] / "docs/storage_redesign/node-storage.example.conf"
    config = {"scenario": "P3", "p3_diagnostics": True, "port_base": port_base, "buffer_pages": 128, "snapshot_threshold": 10000,
              "storage_template": str(template)}
    control = Control(45)
    with patch.dict(os.environ, BUSTUB_FATAL_DIAGNOSTICS="1", LD_PRELOAD=str(shim),
                    BUSTUB_FATAL_SMOKE_DEVICES=str(root / "provision")):
        cluster = Cluster(build, root, config)
    driver = None
    known_fatals = {}
    try:
        driver = Driver(build / "test/storage-e2e-driver", root, control, p3_diagnostic=True)
        endpoints = [cluster.endpoint(node) for node in (1, 2, 3)]
        adapter = Adapter(driver, endpoints, timeout_ms=1200)

        def status(node):
            return driver.send("STATUS", cluster.endpoint(node), 0, 1, "",
                               {"phase": "fatal_smoke"}, timeout_ms=1000)

        def diag(node):
            return root / "nodes" / f"node-{node}" / "first_fatal.json"

        def arm(node, kind, code):
            marker = root / "provision" / f"node-{node}.device.{kind}"
            staged = marker.with_suffix(marker.suffix + ".staged")
            staged.write_text(code)
            staged.rename(marker)
            return marker.with_suffix(marker.suffix + ".fired")

        def write(request, sql):
            result = driver.send("WRITE", cluster.endpoint(leader), 1, request, sql,
                                 {"phase": "fatal_smoke"}, timeout_ms=1500)
            require_success(result, write=True)

        leader = adapter.discover(min(control.deadline, time.monotonic() + 10))["node_id"]
        first, second = sorted({1, 2, 3} - {leader})
        for node in (leader, first, second):
            require(status(node).get("status") == "OK", f"node {node}: pre-injection STATUS must be OK")
            require(diag(node).read_bytes() == b"", f"node {node}: diagnostic should be preopened and empty")

        handled = arm(first, "handled", "1")
        write(1, SCHEMA_SQL)
        await_condition(handled.exists, "no metadata writeback hit the handled fault")
        # A full subsequent foreground write and repeated plain STATUS happen after the fault reached IO.
        write(2, "INSERT INTO bench_state VALUES (1, 1, 1, 0, 0, 'smoke');")
        for _ in range(3):
            require(status(first).get("status") == "OK", "handled pressure stopped the node")
            require(diag(first).read_bytes() == b"", "handled pressure populated the first fatal record")
            time.sleep(0.03)

        # Exercise the real bridge trigger and server metric writers before the injected fatals.
        driver.p3_mark(b"ACTIVE")
        before = time.monotonic_ns()
        update = "UPDATE bench_state SET version = 2 WHERE id = 1;"
        result = driver.send("WRITE", cluster.endpoint(leader), 100, 1, update,
                             {"phase": "turnover_1"}, timeout_ms=1500)
        require_success(result, write=True)
        driver.p3_mark((f"CONFIRM\t1\t{time.monotonic_ns() - before}\t{result['correlation']}"
                        f"\t{result['node_id']}\t{result['committed_index']}\t{result['committed_term']}").encode("ascii"))
        # An owned listening socket completes TCP connect but never sends a reply.
        with socket.socket() as stalled:
            stalled.bind(("127.0.0.1", 0))
            stalled.listen()
            result = driver.send("WRITE", f"127.0.0.1:{stalled.getsockname()[1]}", 100, 2, update,
                                 {"phase": "turnover_1"}, timeout_ms=6000)
            require(result["event"] == "error", result)
        driver.p3_mark(b"IDLE")
        trigger = json.loads((root / "p3_turnover_diagnostic.jsonl").read_bytes())
        require(trigger["trigger"] == "in_flight_5s" and trigger["in_flight"]["request_id"] == 2 and
                trigger["in_flight"]["duration_ns"] >= 5_000_000_000, trigger)
        for node in (1, 2, 3):
            artifact = diag(node).with_name("performance_diagnostic.json")
            await_condition(lambda: artifact.stat().st_size > 0, f"node {node}: no performance export")
            node_sample = json.loads(artifact.read_bytes())
            require(node_sample["node"] == node, node_sample)
            if node == leader:
                sample = next((x for x in node_sample["normal"] if x["client"] == 100 and x["request"] == 1), None)
                require(sample is not None and all(sample[k] is not None for k in (
                    "accepted_ns", "first_prepare_start_ns", "first_prepare_end_ns", "proposed_seen_ns",
                    "commit_seen_ns", "reply_ready_ns")), node_sample)
                for name in ("local_append_api_batch", "state_machine_apply_api"):
                    timing = sample[name]
                    require(timing is not None and timing["first_index"] <= sample["entry_index"] <=
                            timing["last_index"] and timing["term"] == sample["entry_term"] and
                            timing["begin_ns"] > 0 and timing["end_ns"] >= timing["begin_ns"], node_sample)
        print("same-binary turnover trigger, confirmed leader stage sample and three node exports passed", flush=True)

        for node, request, code, exception_type, message in (
                (first, 3, "1", "MetadataCommitBusy", "metadata bodies held by dirty versions or readers"),
                (second, 4, "2", "logic_error", "fatal smoke: independent second node")):
            fired = arm(node, "fatal", code)
            # The second fault can cost quorum, so this write need not confirm. Its existing identity is never retried.
            driver.send("WRITE", cluster.endpoint(leader), 1, request,
                        f"UPDATE bench_state SET version = {request} WHERE id = 1;",
                        {"phase": "fatal_smoke"}, timeout_ms=1500)
            await_condition(fired.exists, f"node {node}: Journal did not hit the fault")
            await_condition(lambda: status(node).get("status") == "UNAVAILABLE",
                            f"node {node}: plain STATUS did not transition to UNAVAILABLE")
            unavailable = status(node)
            require(unavailable["status"] == "UNAVAILABLE" and
                    bytes.fromhex(unavailable["payload_hex"]).decode() == message, unavailable)
            await_condition(lambda: diag(node).stat().st_size > 0,
                            f"node {node}: fatal captured but main-loop export missing")
            evidence = diag(node).read_bytes()
            record = json.loads(evidence)
            require(record["node"] == node and record["message"] == message and
                    exception_type in record["exception_type"], record)
            require(bool(record["observation_boundary"]) and record["monotonic_ns"] > 0 and
                    record["realtime_ns"] > 0 and record["term"] > 0 and
                    record["published"] <= record["apply"] <= record["commit"], record)
            if node == first:
                require(record["metadata"] == {"origin": "preserve_old", "admission": "byte_budget",
                                               "live": 511, "limit": 512, "event": 792, "pending": 5,
                                               "other_nonreloadable": 6, "shared_reloadable": 7,
                                               "sole_reloadable": 8}, record)
            else:
                require(record["metadata"] is None, record)
            known_fatals[node] = evidence
        for node, evidence in known_fatals.items():
            require(status(node).get("status") == "UNAVAILABLE" and diag(node).read_bytes() == evidence,
                    f"node {node}: repeated status changed first fatal")
        require(status(leader).get("status") == "OK" and diag(leader).read_bytes() == b"",
                "healthy leader recorded an unrelated fault")
    finally:
        try:
            if driver is not None:
                driver.close()
        finally:
            cluster.close()
    for node, evidence in known_fatals.items():
        require(diag(node).read_bytes() == evidence, f"node {node}: shutdown changed first fatal")
    print(f"same-binary process smoke passed: handled then fatal on {first}; independent fatal on {second}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--shim", required=True, type=Path)
    parser.add_argument("--port-base", required=True, type=int)
    args = parser.parse_args()
    smoke(args.build.resolve(), args.output.resolve(), args.shim.resolve(), args.port_base)
