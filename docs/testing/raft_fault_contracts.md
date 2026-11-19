# Focused Raft failure contracts — 2026-10-29

Scope: test actual error-producing interleavings in the supported three-voter configuration. This is not a port
of the MIT grader and does not claim 5/7-node, full Figure 8, Byzantine, or permanent-disk-loss repair coverage.
No production hooks or protocol changes are introduced. Code paths were reviewed before writing these tests.

## Added cases and their independent assertions

| Target / test | Failure schedule | Required result |
| --- | --- | --- |
| `raft_node_test` / `GrantedVoteSurvivesPowerLossAndRejectsOtherCandidateInSameTerm` | A positive vote response escapes, then `PowerLossStorage` discards unsynced state and the node is reconstructed | Another candidate in that term is rejected; the original candidate may retry; a later-term vote remains possible and durable |
| `raft_node_test` / `PreviousTermMajorityWaitsForCurrentTermEntry` | Actual three-node RPCs put an old-term command on the new majority, while one-entry batches delay the current-term NOOP | No premature commit/Apply; delivery of the NOOP subsequently commits the prefix and yields the literal balance `90` |
| `raft_node_test` / `HigherTermDuringAppendSuppressesOldTrafficAndUncommittedApply` | A real storage worker blocks in append while the protocol owner receives a higher term | No old-term replication escapes, no uncommitted business effect appears, restart preserves the commit boundary, and the new leader may replace that suffix |
| `raft_node_test` / `ReadRoundWaitsForBlockedCommittedApplyToPublish` | A read probe is outstanding; a write commits; Apply blocks while its read response arrives | Published index remains behind commit until Apply completes; the read round then completes and the literal value is available |
| `raft_node_test` / `HigherTermDuringCommittedApplyKeepsDataButCancelsOldReadRound` | Higher term and old read ACK arrive while a committed Apply is blocked | Committed data is applied and survives restart, while the former read round cannot complete; later append still progresses |
| `raft_fault_schedule_test` / `ConflictingProposalPipelinesHealWithoutResurrectingOldTail` × 3 seeds | Forty minority-only proposals conflict with 24 replacement-leader proposals; heal over dropped/duplicated/reordered RPCs and restart | Confirmed prefix and all new literal key/value pairs survive; all 40 old keys remain absent; new work can commit |
| `final_performance_test` / `FailedPartialApplyCannotPublishCheckpointOrSnapshot` | The second row update has an invalid old-version condition after the first changes; checkpoint worker flushes active pages, then attempts capture | Fail-stopped state cannot produce a shared snapshot or advance the checkpoint root; reopening the actual object backend yields original balances and matching session boundary |
| `final_performance_test` / `UnpublishedObjectSnapshotCannotReplaceRecoveryBaseOrCommittedSuffix` | Reopen the object backend with a partial download, and separately a complete-but-unpublished snapshot at a higher index | Recovery uses the published snapshot plus committed suffix; candidate data does not appear and commit/published indexes remain correct |

The October 28 additions above comprise ten GoogleTest instances. The two object-candidate states are subcases of
one test. The October 29 paper-gap additions below are counted separately.

## Paper-gap additions (2026-10-29)

| Target / test | Contract and independent observation |
| --- | --- |
| `raft_node_test` / `FollowerAppendAckSurvivesPowerLossBeforeCommit` | Observe success ACK, lose volatile/unsynced state, recover the exact uncommitted payload, then commit and restart again |
| `raft_node_test` / `FailedFollowerAppendOrReplacementNeverAcknowledgesSuccess` | Append and conflicting suffix replacement each fail before write and after fsync; no success response or Apply may escape |
| `raft_node_test` / `ShortAppendCommitsOnlyMatchedPrefixAndDoesNotTruncateMatchingSuffix` | Heartbeat proves only index 1, short append only index 2; neither commits the extra old tail. A matching shorter append preserves it until a real conflict replaces it |
| `raft_node_test` / `HigherTermStillStopsLeaderWhenPendingRpcQueueIsFull` | Block actual append worker, fill pending messages, then deliver higher term. Leader readiness/read admission stop immediately even if the RPC cannot queue; retry progresses after release |
| `raft_node_test` / `SnapshotWorkerCompletionCannotSendAfterLeaderLosesTerm` | Block a real snapshot body read after Offer negotiation, change term, then finish/join worker. Poll with normal sending enabled; no old snapshot chunk escapes |
| `raft_node_test` / `QueuedSnapshotDecodeCannotInstallAfterSessionOrTermReplacement` | Occupy both real codec workers with gated outgoing reads, enqueue actual LZ4 decoding, then replace the session (same term and higher term). The late result cannot install; the new negotiated compressed snapshot subsequently installs exact values |
| Existing `FailedHigherTermPersistenceSendsNoRpcResponseForEveryEntryPoint` | Extended from six to all eight current RPC variant types, including both SnapshotOffer entry points |
| `session_table_test` / `WindowAckAndCloseRestoreRetirementWithoutReexecutingOldRequests` | Fill eight-result window, retain exact responses, reject changed payload/invalid ACK/partial CLOSE, apply ACK, serialize/recover retirement, then CLOSE; admission alone cannot erase results |
| `snapshot_store_test` / `CompressedBlocksRejectDamageAndRetainBudgetUntilConsumerReleases` | Decode a real nonempty LZ4 block, retain bytes after worker completion, reject admission under pressure, reject wrong raw length/truncated block, then admit again after ownership release |
| `snapshot_store_test` / `FullOrdinaryQueueLeavesCheckpointSlotAndCloseDrainsAcceptedWork` | Four ordinary outstanding completions cannot consume the reserved build slot; executor destruction finishes every accepted nonempty block |
| `rpc_codec_test` / `SnapshotExtensionsMatchIndependentWireFixtures` | Six independently assembled literal frames cover Offer, encoding negotiation, REUSE with different source/destination offsets, and compressed fields; expected bytes do not invoke the production codec/checksum |
| `final_performance_test` / `ObjectProcessCrashRecoversVoteBusinessResultAndOnlyCommittedAck` | Child uses actual NodeStorage/object stores and exits with `_exit` before any destructor. Parent restores checkpoint, replays committed debit once, preserves vote/result, and distinguishes durable-but-uncommitted ACK from committed ACK not yet applied |
| `final_performance_test` / `SharedSnapshotDeltaRejectsWrongBaseAndOldSessionAndRestoresExactRows` | Real 96-row page snapshots, a copied common base in another namespace, one changed row; require actual REUSE, reject absent/wrong base and old session, compare complete received bytes and restored literal SQL results |

These are twelve new cases plus one expanded existing case. They exercise fixed three-voter behavior; they do not
add membership changes, PreVote, leader transfer, or a new snapshot executor. All production APIs are unchanged.
The process-crash case covers explicit returned-durable boundaries, not arbitrary instruction cuts, torn writes,
host power failure, or loss of the device. Worker tests cover explicit outgoing and incoming completion schedules;
all possible thread interleavings are not claimed exhaustively covered. The delta contract
checks store fallback admission, not every network fallback/reordering combination.

## Boundaries and existing tests reused

- The direct asynchronous tests use `RaftNode`, not `SynchronousTestNode`. Test-owned gates override existing virtual
  storage/FSM operations; the production executors still execute the work. Gate entry establishes the schedule;
  bounded polling only waits for progress. Teardown releases gates even after an assertion fails.
- The vote test uses the existing power-loss storage model. Its fixture syncs `root/raft` and `root` during setup,
  before voting or injecting faults, matching the production directory prerequisite. There is no extra sync in
  the vote/restart sequence. The October 28 object tests close/reopen real storage to forget
  volatile state; they do **not** simulate a torn device write or SIGKILL at an instruction boundary.
- The partial-Apply test deliberately corrupts the second command's old-version precondition to reach a real
  partial mutation. That batch must fail again if replayed: it is not evidence that an invalid committed batch can
  be repaired or that every transient Apply failure is recoverable. It checks the fail-stop capture fence and
  isolation of the previously published checkpoint. The original two-row batch is validated before corruption,
  and the test checks the specific old-row error, rejected reads, and fail-stop capture errors. It does not read
  the stopped FSM's partial state or introduce a production accessor to bypass that protection.
- Read-round tests exercise the core handoff; existing `ReadIndexUsesUniqueContextAndCannotReuseHeartbeatAcks`,
  `OneWayResponseLossCannotCompleteReadIndex`, and SQL whole-batch/read-write tests cover other read contracts.
- Existing `InstallSnapshotCrashMatrixRecoversOnlyCompleteOldOrNewState` and recovery-helper matrices cover named
  persistence boundaries and committed-suffix decisions. The object tests add backend-specific reopening evidence.
- Existing `AmbiguousCommitNotificationLossStillRestoresExactOnceSessionOnNewLeader` checks non-idempotent `+7`,
  lost notification, leader change, and byte-exact cached response; it is reused rather than duplicated.
- Storage/Raft recovery, read barriers, and business capture are separate layers. Passing these component tests
  does not establish end-to-end correctness for every combination of asynchronous SQL and physical device faults.

## Run once, retain failures

From a fresh shell:

```bash
cd /home/qwzx/projects/bustub-20241207-2024fall
bash test/support/run_raft_fault_checks.sh
```

The runner uses the existing local GCC 16 toolchain, an isolated Release build at `.cache/raft-fault-checks/build`,
and two compilation jobs. It builds/runs seven existing targets: `raft_node_test`, `raft_fault_schedule_test`,
`final_performance_test`, `raft_bustub_cluster_test`, `snapshot_store_test`, `session_table_test`, and `rpc_codec_test`.
The object/backend target has a 300-second safety deadline; other targets retain 180 seconds. It neither launches P1–P4 nor retries
failed cases. This run is not a sanitizer run or a full process/SQL acceptance run.

Results go to a fresh `test-results/raft-faults-<time>-<suffix>` directory: configuration/build logs, compiler and
CMake configuration, Git SHA/status/diff, a copy of this runner, test binary hashes, per-target logs/GoogleTest JSON,
and `summary.json`. A timeout, zero executed cases, missing report, or nonzero exit is a failure; later targets then
remain unrun. `summary.json` is written after tests start, so configure/build failures instead point to their logs.

## Validation status

Implementation and assertions reviewed; compiler syntax checks and runner static checks performed.

- User run `test-results/raft-faults-20261028-121805-jH6sEU`: all five targets built. `raft_node_test` executed
  36 cases, with 35 passing and the new vote/power-loss case failing. The runner stopped; the other four targets
  did not execute. The saved log and JSON remain unchanged.
- Diagnosis: the fixture bypassed `NodeDirectory` and failed to persist the `raft` directory entry in its parent.
  The power-loss model consequently discarded the entire subtree, including otherwise synced `HARD_STATE`.
  The fix persists the initial directory tree before any protocol operation; it does not relax the model or assertions.
- Focused verification `test-results/raft-vote-fix-20261028-145056-i59nolr1`: rebuilt `raft_node_test` and ran all
  eight cases that use `FaultInjectedNode` once. All eight passed, including both vote/restart cycles and the
  existing persistence-failure cases. Compiler: GCC 16.2.0, Release. The directory contains the source diff, binary
  hash, exact command, build log, test log, GoogleTest JSON, and summary.
- User run `test-results/raft-faults-20261028-145615-0a606a`: `raft_node_test` passed 36/36 and
  `raft_fault_schedule_test` passed 19/19, including all three new conflicting-pipeline seeds.
  `final_performance_test` passed 4/5. The partial-Apply test incorrectly called `GetRow` after deliberately
  stopping the FSM; the expected read rejection escaped the test before its capture/recovery assertions.
  `raft_bustub_cluster_test` and `snapshot_store_test` did not run because the runner stops on failure.
- The test now expects the stopped read to fail, checks the specific Apply/capture errors, and retains the
  checkpoint-root and reopened balance/session assertions. Production code and stop protections are unchanged.
- Focused verification `test-results/raft-capture-fix-20261028-153541-27sos4yf`: rebuilt `final_performance_test`
  with GCC 16.2.0, Release, and ran only the repaired case once. It passed in 13.99 seconds, including reopening
  the object backend at checkpoint index 2 with balances 100/200 and the original session boundary. Logs, JSON,
  source diff, compiler/build configuration, exact command, and binary hash are saved there. The preceding
  local compile failure is retained in `test-results/raft-capture-fix-20261028-153426-b_1z648a`; no case ran there.
- At the end of October 28, a complete post-fix run was still pending. That historical gap is closed by the
  October 29 runs below; historical successes were not substituted for the previously unexecuted targets.
- October 29 intermediate run `test-results/raft-faults-20261029-123105-ZJFKcn`: seven targets, 92/92 cases
  passed once. This precedes the final incoming-decode race case and is retained as intermediate evidence.
- October 29 final run `test-results/raft-faults-20261029-123540-DUbCkJ`: seven targets, **93/93 cases passed**:
  `raft_node_test` 42, `raft_fault_schedule_test` 19, `final_performance_test` 7, `raft_bustub_cluster_test` 2,
  `snapshot_store_test` 11, `session_table_test` 8, `rpc_codec_test` 4. Each target ran once without retries.
  GCC 16.2.0, Release; base HEAD `ecd8eaac5e40cee506f20863f7aeb9eda33a9d71` plus the recorded working-tree
  `source.diff`, runner copy and binary hashes. Production files are unchanged. This is component/process-boundary
  evidence, not a sanitizer run, P1–P4 performance run, full network/SQL acceptance, or the MIT original grader.
- Development focused runs and build logs are retained in
  `test-results/raft-paper-gaps-20261029-122300-mx2upg6_`. The final seven-target run is the authoritative
  combined result for this patch. Shell/Python syntax checks and `git diff --check` also passed.
