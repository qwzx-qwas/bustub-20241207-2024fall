#!/usr/bin/env bash
# One real piggyback request. Both follower routes enforce the ceiling before it starts.
set -euo pipefail
source "$(dirname -- "${BASH_SOURCE[0]}")/../../support/raft_process_harness.sh"
RAFT_ELECTION_TIMEOUT_MIN_MS=1500
RAFT_ELECTION_TIMEOUT_MAX_MS=2500
RAFT_CLIENT_TIMEOUT_MS=30000
raft_harness_init "${1:?build directory}" "${2:?port base}" "${3:?new artifact directory}" window-ack-failover
root=$RAFT_ARTIFACT_ROOT
for node in 1 2 3; do
  raft_start_message_proxy "$node" "$((RAFT_PORT_BASE + 200 + node))" "$root/proxy-$node"
done
raft_start_all_nodes
leader=$(raft_find_leader)
raft_client_call_strict "$leader" write --client-id 80 --request-id 1 \
  --sql 'CREATE TABLE win(id int PRIMARY KEY, v int);'
first=(window-write --client-id 81 --request-id 1 --sql 'INSERT INTO win VALUES (1, 10);')
second=(window-write --client-id 81 --request-id 2 --ack-through 1 --sql 'UPDATE win SET v=v+7 WHERE id=1;')
initial=$(raft_client_call_strict "$leader" "${first[@]}")
printf '%s\n' "$initial" > "$root/first.txt"
term=$(raft_status_field "$initial" entry_term)
initial_index=$(raft_status_field "$initial" committed_index)
ack_index=$((initial_index + 1))
blocked="blocked-$leader-$term-$((ack_index + 1))"
followers=()
for node in 1 2 3; do
  if [[ $node != "$leader" ]]; then
    followers+=("$node")
    printf '%s\n' "$ack_index" > "$root/proxy-$node/ceiling.tmp"
    mv -- "$root/proxy-$node/ceiling.tmp" "$root/proxy-$node/append-ceiling-from-$leader"
  fi
done

"$RAFT_CLIENT_BIN" "${second[@]}" --endpoint "127.0.0.1:$(raft_client_port "$leader")" --timeout-ms 30000 \
  > "$root/interrupted.txt" 2>&1 &
caller=$!
raft_register_aux_process piggyback "$caller"
for _ in $(seq 1 500); do
  if [[ -e $root/proxy-${followers[0]}/$blocked || -e $root/proxy-${followers[1]}/$blocked ]]; then break; fi
  sleep 0.01
done
if [[ ! -e $root/proxy-${followers[0]}/$blocked && ! -e $root/proxy-${followers[1]}/$blocked ]]; then
  echo "no follower observed the blocked business entry in term $term" >&2
  exit 1
fi
before=$(raft_status "$leader" 900)
printf '%s\n' "$before" > "$root/before-kill.txt"
if [[ $(raft_status_field "$before" term) != "$term" || $(raft_status_field "$before" leader_ready) != 1 ||
      $(raft_status_field "$before" published_applied_index) != "$ack_index" ||
      $(raft_status_field "$before" commit_index) != "$ack_index" ]]; then
  echo "old Leader did not publish exactly the ACK boundary" >&2
  exit 1
fi
kill -0 "$caller"
raft_stop_node "$leader" KILL
raft_wait_aux_process piggyback 1
if ! raft_is_retryable_transport_failure "$(<"$root/interrupted.txt")"; then
  echo "unexpected interrupted client outcome; see interrupted.txt" >&2
  exit 1
fi

replacement=$(raft_find_leader "$leader")
after=$(raft_status "$replacement" 901)
printf '%s\n' "$after" > "$root/replacement.txt"
new_term=$(raft_status_field "$after" term)
if (( new_term <= term )); then echo "replacement did not enter a new term" >&2; exit 1; fi
read_value() {
  raft_client_call_strict "$replacement" read --request-id "$1" --consistency linearizable \
    --sql 'SELECT v FROM win WHERE id=1;'
}
raft_client_expect_status "$replacement" RESULT_EXPIRED "${first[@]}"
before_retry=$(read_value 902)
raft_assert_query_exact "$before_retry" $'win.v\n10'
retry=$(raft_client_call_strict "$replacement" "${second[@]}")
after_retry=$(read_value 903)
raft_assert_query_exact "$after_retry" $'win.v\n17'
replay=$(raft_client_call_strict "$replacement" "${second[@]}")
printf '%s\n' "$retry" > "$root/retry.txt"
printf '%s\n' "$replay" > "$root/replay.txt"
receipt=$(raft_status_field "$retry" response_bytes)
if [[ $(raft_status_field "$retry" request_id) != 2 || $(raft_status_field "$retry" entry_term) != "$new_term" ||
      $(raft_status_field "$replay" response_bytes) != "$receipt" ]]; then
  echo "retry or replay did not return the expected window-write receipt" >&2
  exit 1
fi
final=$(read_value 904)
raft_assert_query_exact "$final" $'win.v\n17'
echo "window ACK failover passed; artifacts: $root"
