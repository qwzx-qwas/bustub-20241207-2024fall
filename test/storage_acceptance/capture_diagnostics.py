#!/usr/bin/env python3
"""Opt-in external sampling of one existing acceptance run; never starts nodes."""

import argparse
import json
import signal
import subprocess
import time
from pathlib import Path


def events(path, offsets):
    if not path.exists():
        return
    with path.open() as source:
        source.seek(offsets.get(path, 0))
        while True:
            line = source.readline()
            if not line.endswith("\n"):
                return  # Retry an incompletely published line on the next poll.
            offsets[path] = source.tell()
            yield json.loads(line)


def capture(args, nodes, trigger, number):
    root = args.output / f"capture-{number}"
    root.mkdir()
    # Only attach to the nodes recorded by this run, still using its data paths.
    for pid in nodes.values():
        command = (Path("/proc") / str(pid) / "cmdline").read_bytes().split(b"\0")
        if not any(str(args.run / "nodes").encode() in part for part in command):
            raise RuntimeError(f"PID {pid} no longer belongs to this run")
    pids = ",".join(str(pid) for pid in nodes.values())
    commands = {"pidstat": ["pidstat", "-h", "-t", "-u", "-r", "-d", "-w", "-p", pids,
                                      "1", str(args.seconds)]}
    if not args.no_perf:
        commands["perf"] = [str(args.perf), "record", "-e", "cpu-clock:u", "-F", "49",
                                      "--call-graph", "dwarf,8192", "--clockid", "mono", "-p", pids,
                                      "-o", str(root / "perf.data"), "--", "sleep", str(args.seconds)]
    record = {"trigger": trigger, "nodes": nodes, "started_monotonic_ns": time.monotonic_ns(),
              "commands": commands, "exit_codes": {}, "diagnostic_only": True}
    children, logs = {}, []
    try:
        for name, command in commands.items():
            log = (root / f"{name}.log").open("wb")
            logs.append(log)
            children[name] = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        if args.stacks:
            # ptrace briefly stops the node: these timings are not baseline data.
            for node, pid in nodes.items():
                command = ["gdb", "-nx", "-batch", "-iex", "set auto-load off",
                                    "-iex", "set debuginfod enabled off", "-ex", "set pagination off",
                                    "-ex", "thread apply all bt 16", "-ex", "detach", "-p", str(pid)]
                record["commands"][f"stack-{node}"] = command
                with (root / f"stack-{node}.log").open("wb") as log:
                    try:
                        result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=20)
                        record["exit_codes"][f"stack-{node}"] = result.returncode
                    except subprocess.TimeoutExpired:
                        record["exit_codes"][f"stack-{node}"] = "timeout"
        for name, child in children.items():
            record["exit_codes"][name] = child.wait(timeout=args.seconds + 30)
    finally:
        for child in children.values():
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
        for log in logs:
            log.close()
        record["ended_monotonic_ns"] = time.monotonic_ns()
        (root / "capture.json").write_text(json.dumps(record, indent=2) + "\n")
    return all(code == 0 for code in record["exit_codes"].values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True, help="one case directory, may not exist yet")
    parser.add_argument("--output", type=Path, required=True, help="new diagnostic directory")
    parser.add_argument("--stop-file", type=Path, help="stop waiting when the owning runner creates this file")
    parser.add_argument("--when", choices=("measure", "stall", "restart"), required=True)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--stall-seconds", type=int, default=10)
    parser.add_argument("--min-request-id", type=int, default=0, help="first eligible turnover write for stall sampling")
    parser.add_argument("--captures", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=6600)
    parser.add_argument("--perf", type=Path, default=Path("/usr/lib/linux-tools/6.8.0-142-generic/perf"))
    parser.add_argument("--no-perf", action="store_true", help="explicitly collect only pidstat/optional stacks")
    parser.add_argument("--stacks", action="store_true", help="also briefly stop each node for a GDB backtrace")
    args = parser.parse_args()
    if min(args.seconds, args.stall_seconds, args.captures, args.wait_seconds) <= 0:
        parser.error("durations and counts must be positive")
    if args.min_request_id < 0 or (args.min_request_id and args.when != "stall"):
        parser.error("--min-request-id requires stall sampling and a nonnegative ID")
    args.run = args.run.resolve()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    summary = {"captures": 0, "diagnostic_only": True, "min_request_id": args.min_request_id}
    try:
        summary["status"] = observe(args, summary)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        summary.update(status="tool_error", error=str(error))
    summary["tools_succeeded"] = False if summary["status"] == "tool_error" else (True if summary["captures"] else None)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return 0 if summary["status"] in ("captured", "no_trigger") else 1


def p3_turnover_stage(run):
    for item in events(run / "stages.jsonl", {}):
        if item["event"] == "start" and item["stage"] == "turnover":
            return "turnover_entered"
    return "turnover_not_entered"


def observe(args, summary):
    def stop_requested():
        return (args.run / "result.json").exists() or (args.stop_file and args.stop_file.exists())

    offsets, nodes, pending, captured = {}, {}, {}, set()
    stage, restart = None, None
    deadline = time.monotonic() + args.wait_seconds
    while True:
        stopping = stop_requested()
        if time.monotonic() >= deadline and not (stopping and args.when == "stall"):
            return "wait_timeout"
        if args.when == "stall":
            # Drain complete records even on the last poll, without attaching to stopped nodes.
            for item in events(args.run / "logical_history.jsonl", offsets):
                if item["kind"] != "WRITE" or not item["phase"].startswith("turnover_"):
                    continue
                if item["event"] == "start":
                    summary.setdefault("first_turnover_logical_request_id", item["request_id"])
                    if item["request_id"] >= args.min_request_id:
                        pending[item["logical_id"]] = item
                elif item["event"] == "end":
                    pending.pop(item["logical_id"], None)
                    if item.get("outcome") == "SUCCESS" and item.get("committed_index") is not None:
                        summary.setdefault("first_confirmed_turnover_request_id", item["request_id"])
            if stopping:
                if p3_turnover_stage(args.run) == "turnover_not_entered":
                    return "turnover_not_entered"
                if "first_turnover_logical_request_id" not in summary:
                    return "turnover_no_logical_write"
        elif stopping:
            stages = args.run / "stages.jsonl"
            if not stages.exists() or stages.stat().st_size == 0:
                return "workload_not_started"
        if stopping:
            return "captured" if captured else "no_trigger"
        for item in events(args.run / "faults.jsonl", offsets):
            if item["event"] == "started":
                nodes = item["nodes"]
            elif item["event"] == "exit_waited":
                nodes.pop(str(item["node"]), None)
            elif item["event"] == "restart_acknowledged":
                nodes[str(item["node"])] = item["pid"]
                restart = item
        if args.when != "stall":
            for item in events(args.run / "stages.jsonl", offsets):
                stage = item["stage"] if item["event"] == "start" else None
        trigger = None
        if args.when == "measure" and stage == "measure":
            trigger = {"kind": "measure", "id": "measure"}
        elif args.when == "restart" and restart:
            trigger = {"kind": "restart", "id": f"restart-{restart['pid']}", "event": restart}
        elif args.when == "stall":
            for identity, item in pending.items():
                if identity not in captured and time.monotonic_ns() - item["started_python_ns"] >= args.stall_seconds * 10**9:
                    trigger = {"kind": "slow_turnover_request", "id": identity, "request": item}
                    break
        if trigger and trigger["id"] not in captured and nodes:
            if args.when == "stall" and stop_requested():
                continue  # Re-read the tail after the stop signal, then classify it.
            captured.add(trigger["id"])
            count = len(captured)
            summary["captures"] = count
            if not capture(args, nodes, trigger, count):
                return "tool_error"
            print(f"capture {count}: {trigger['kind']} -> {args.output}", flush=True)
            if count == args.captures:
                return "captured"
        time.sleep(0.5)


if __name__ == "__main__":
    def interrupted(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupted)
    raise SystemExit(main())
