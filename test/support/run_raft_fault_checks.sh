#!/usr/bin/env bash
# Build and run the focused Raft failure contracts once; never retry a failure.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
if [[ ${1:-} == --help ]]; then
  echo 'Usage: bash test/support/run_raft_fault_checks.sh'
  echo 'Builds seven existing targets, runs each once, and saves logs/JSON/provenance in test-results/raft-faults-*.'
  exit 0
fi
[[ $# == 0 ]] || { echo 'Only --help or no arguments are supported.' >&2; exit 2; }
export PYTHONDONTWRITEBYTECODE=1
compiler_root="$PWD/.cache/toolchains/gcc-16.2.0"
[[ -x "$compiler_root/bin/g++" ]] || { echo "Missing compiler: $compiler_root/bin/g++" >&2; exit 2; }
export LD_LIBRARY_PATH="$compiler_root/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
build="$PWD/.cache/raft-fault-checks/build"
mkdir -p test-results
result=$(mktemp -d "$PWD/test-results/raft-faults-$(date +%Y%m%d-%H%M%S)-XXXXXX")
printf 'Results: %s\n' "$result"
git rev-parse HEAD > "$result/commit.txt"
git status --short > "$result/status.txt"
git diff --binary HEAD > "$result/source.diff"
cp -- test/support/run_raft_fault_checks.sh "$result/runner.sh"
"$compiler_root/bin/g++" --version > "$result/compiler.txt"

run_logged() {
  local label=$1 log=$2 code
  shift 2
  printf '[RUN] %s; log=%s\n' "$label" "$log"
  if "$@" > "$log" 2>&1; then
    printf '[OK] %s\n' "$label"
  else
    code=$?
    tail -n 50 -- "$log" >&2
    printf '[FAILED] %s, exit=%s; full log=%s\n' "$label" "$code" "$log" >&2
    return "$code"
  fi
}
targets=(raft_node_test raft_fault_schedule_test final_performance_test raft_bustub_cluster_test snapshot_store_test session_table_test rpc_codec_test)
run_logged Configure "$result/configure.log" cmake -S . -B "$build" -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_C_COMPILER="$compiler_root/bin/gcc" -DCMAKE_CXX_COMPILER="$compiler_root/bin/g++"
run_logged Build "$result/build.log" cmake --build "$build" --target "${targets[@]}" -j 2
cp -- "$build/CMakeCache.txt" "$result/CMakeCache.txt"
python3 - "$build" "$result" "${targets[@]}" <<'PY'
import hashlib
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
from datetime import datetime, timezone

build, result = map(Path, sys.argv[1:3])
names = sys.argv[3:]
# Reuse the component gate's parser: a zero exit with zero executed cases fails.
count_tests = runpy.run_path('test/legacy_raft/e2e/raft_gtest_gate.py')['executed_test_count']
environment = dict(os.environ)
for key in ('GTEST_TOTAL_SHARDS', 'GTEST_SHARD_INDEX', 'GTEST_SHARD_STATUS_FILE'):
    environment.pop(key, None)
summary = {'started_utc': datetime.now(timezone.utc).isoformat(), 'passed': False, 'results': []}
for name in names:
    binary = build / 'test' / name
    report, log = result / (name + '.json'), result / (name + '.log')
    command = [str(binary), '--gtest_color=no', '--gtest_filter=*', '--gtest_repeat=1',
               '--gtest_shuffle=0', '--gtest_output=json:' + str(report)]
    print(f'[RUN] {name}; log={log}', flush=True)
    record = {'target': name, 'sha256': hashlib.sha256(binary.read_bytes()).hexdigest(), 'command': command}
    with log.open('w') as output:
        try:
            process = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, env=environment,
                                     timeout=300 if name == 'final_performance_test' else 180)
            record['exit'] = process.returncode
            record['executed'] = count_tests(report)
            record['passed'] = process.returncode == 0 and record['executed'] > 0
        except (subprocess.TimeoutExpired, RuntimeError) as error:
            record.update(passed=False, error=str(error))
    summary['results'].append(record)
    (result / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    if not record['passed']:
        print('\n'.join(log.read_text(errors='replace').splitlines()[-50:]), file=sys.stderr)
        print(f'[FAILED] {name}; {record}; remaining targets were not run.', file=sys.stderr)
        sys.exit(1)
    print(f'[OK] {name}: {record["executed"]} cases', flush=True)
summary['passed'] = True
(result / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
print(f'All selected checks passed. Summary: {result / "summary.json"}')
PY
