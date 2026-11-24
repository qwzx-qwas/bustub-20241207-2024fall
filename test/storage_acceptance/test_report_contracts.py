"""Offline reporting contracts; no nodes, network, or production hooks."""

from copy import deepcopy
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from capture_diagnostics import observe
from p2_publication import publication_bounds
from report import summarize_logical
from runtime import Cluster


class DiagnosticContractsTest(unittest.TestCase):
    def test_storage_status_preserves_unavailability_and_transport_error(self):
        cluster = Cluster.__new__(Cluster)
        cluster.object_storage, cluster.port_base = True, 39100
        cluster._state_lock, cluster.running = threading.Lock(), {1: 11, 2: 12, 3: 13}
        unavailable = {"event": "return", "status": "UNAVAILABLE", "endpoint": cluster.endpoint(2),
                       "call_ns": 100, "return_ns": 108, "correlation": 51,
                       "payload_hex": b"metadata bodies held by dirty versions or readers".hex()}
        transport = {"event": "error", "endpoint": cluster.endpoint(3), "call_ns": 110, "return_ns": 120,
                     "correlation": 52, "error": "cannot connect to client endpoint"}
        success = {"storage_version": 1, "data_committed_bytes": 4096}
        cluster.driver = Mock()
        cluster.driver.send.side_effect = [{"event": "return", "status": "OK",
                                            "payload_hex": json.dumps(success).encode().hex()},
                                           deepcopy(unavailable), deepcopy(transport)]
        sample = cluster.storage_usage()
        self.assertEqual(sample["details"], {"1": success})
        self.assertEqual(sample["by_node"], {"1": 4096})
        self.assertEqual(sample["unavailable"], {"2": unavailable, "3": transport})
        self.assertFalse(sample["complete"])
        self.assertIsNone(sample["total_bytes"])

    def test_p2_bound_uses_an_independent_return_in_the_same_term(self):
        logical = {"logical_id": "L", "phase": "measure", "kind": "WRITE", "outcome": "SUCCESS",
                   "attempts": 1, "client_id": 7, "request_id": 1, "committed_index": 22}
        write = {"event": "return", "node_id": 1, "term": 3, "client_id": 7, "request_id": 1,
                 "status": "COMMITTED", "call_ns": 100, "return_ns": 160, "correlation": 1,
                 "published_applied_index": 22, "committed_term": 3, "committed_index": 22, "committed_request_id": 1}
        history = [({"kind": "WRITE", "logical_id": "L"}, write)]
        for corr, (node, term, published, end) in enumerate(((2, 3, 22, 110), (1, 2, 22, 115),
                                                              (1, 3, 21, 120), (1, 3, 22, 140)), 2):
            history.append(({"kind": "STATUS"}, {**write, "status": "OK", "node_id": node, "term": term,
                                                 "published_applied_index": published, "return_ns": end,
                                                 "correlation": corr}))
        logicals = [logical, {**logical, "logical_id": "R", "attempts": 2}]
        with (patch("p2_publication.records", return_value=logicals),
              patch("p2_publication.joined_history", return_value=history)):
            bound, counts = publication_bounds(Path("."))
        self.assertEqual((bound["witness_correlation"], bound["post_publication_lower_bound_ns"]), (5, 20))
        self.assertEqual((counts["measured_writes"], counts["single_attempt_successes"],
                          counts["with_publication_witness"]), (2, 1, 1))

    def test_observer_end_signal_and_wait_deadline_are_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = SimpleNamespace(run=root, stop_file=None, wait_seconds=10, when="stall", min_request_id=29772)
            (root / "result.json").write_text("{}")
            stages = root / "stages.jsonl"
            stages.write_text('{"event":"start","stage":"prepare"}\n')
            self.assertEqual(observe(args, {}), "turnover_not_entered")
            with stages.open("a") as log:
                log.write('{"event":"start","stage":"turnover"}\n')
            self.assertEqual(observe(args, {}), "turnover_no_logical_write")

            write = {"kind": "WRITE", "phase": "turnover_1", "logical_id": "L1", "request_id": 7}
            logical = root / "logical_history.jsonl"
            logical.write_text(json.dumps({**write, "event": "start"}) + "\n")
            summary = {}
            self.assertEqual(observe(args, summary), "no_trigger")
            self.assertEqual(summary, {"first_turnover_logical_request_id": 7})
            with logical.open("a") as log:
                log.write(json.dumps({**write, "event": "end", "outcome": "SUCCESS", "committed_index": 81}) + "\n")
            summary = {}
            self.assertEqual(observe(args, summary), "no_trigger")
            self.assertEqual(summary["first_confirmed_turnover_request_id"], 7)
            (root / "result.json").unlink()
            with patch("capture_diagnostics.time.monotonic", side_effect=[0, 10]):
                self.assertEqual(observe(args, {}), "wait_timeout")


class LogicalReportTest(unittest.TestCase):
    def history(self, root, requests):
        events = []
        for number, (phase, start, end, deadline, outcome, attempts) in enumerate(requests):
            item = {"logical_id": str(number), "phase": phase,
                    "started_python_ns": start * 10**9, "deadline_python_ns": deadline * 10**9}
            events.extend([{**item, "event": "start"},
                           {**item, "event": "end", "outcome": outcome, "attempts": attempts,
                            "observed_until_python_ns": end * 10**9, "elapsed_ns": (end - start) * 10**9}])
        (root / "logical_history.jsonl").write_text("".join(json.dumps(x) + "\n" for x in events))

    def test_turnover_keeps_timeout_excludes_reconcile_and_counts_idle_time(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "measurement_windows.json").write_text(json.dumps([
                {"phase": "turnover_1", "python_start_ns": 100 * 10**9, "python_end_ns": 200 * 10**9},
                {"phase": "turnover_2", "python_start_ns": 300 * 10**9, "python_end_ns": 400 * 10**9}]))
            (root / "turnover_progress.json").write_text(json.dumps({"observed_seconds": 600}))
            self.history(root, [("load", 1, 2, 61, "SUCCESS", 1),
                                ("turnover_1", 110, 115, 170, "SUCCESS", 2),
                                ("verify_round_1", 205, 207, 265, "SUCCESS", 1),
                                ("turnover_2", 310, 312, 370, "SUCCESS", 1),
                                ("turnover_2", 330, 390, 390, "UNCONFIRMED", 3),
                                ("reconcile", 450, 455, 510, "SUCCESS", 1)])
            result = summarize_logical(root, None)
        self.assertEqual(result["logical_operations"], 3)
        self.assertEqual(result["outcomes"], {"SUCCESS": 2, "UNCONFIRMED": 1})
        self.assertEqual(result["retry_attempts"], 3)
        self.assertEqual(result["deadline_misses"], 1)
        self.assertEqual(result["censored"]["min_observed_ms"], 60000)
        self.assertIsNone(result["full_population_p99_ms"])
        self.assertEqual(result["window_seconds"], 600)
        self.assertAlmostEqual(result["success_ops_per_second"], 2 / 600)

    def test_single_window_keeps_drain_tail_out_of_goodput(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.history(root, [("measure", 105, 109, 165, "SUCCESS", 1),
                                ("measure", 109, 111, 169, "SUCCESS", 1),
                                ("measure", 104, 110, 110, "UNCONFIRMED", 2)])
            result = summarize_logical(root, {"phase": "measure", "python_start_ns": 100 * 10**9,
                                               "python_end_ns": 110 * 10**9})
        self.assertEqual(result["window_successes"], 1)
        self.assertEqual(result["tail_successes"], 1)
        self.assertEqual(result["deadline_misses"], 1)
        self.assertAlmostEqual(result["success_ops_per_second"], 0.1)


if __name__ == "__main__":
    unittest.main()
