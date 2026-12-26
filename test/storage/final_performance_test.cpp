// Focused final-acceptance contracts. All IO uses existing production components.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/syscall.h>
#include <cerrno>
#include <unistd.h>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <future>
#include <cstring>
#include <optional>
#include <vector>

#include "../../src/storage/disk/object_transaction_internal.h"
#include "../../src/raft/object_log_store.h"
#include "../../src/raft/object_snapshot_store.h"
#include "../../tools/bustub-node/storage_config.h"
#include "../storage_acceptance/p3_turnover.h"
#include "common/byte_codec.h"
#include "distributed/client_protocol.h"
#include "distributed/node_performance_diagnostic.h"
#include "distributed/command.h"
#include "distributed/raft_state_machine.h"
#include "distributed/request_fingerprint.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "raft/in_memory_raft_transport.h"
#include "raft/log_store.h"
#include "raft/object_storage.h"
#include "raft/persistent_state.h"
#include "raft/raft_node.h"
#include "raft/snapshot_store.h"
#include "raft/synchronous_test_node.h"
#include "recovery/node_directory.h"
#include "recovery/page_snapshot.h"
#include "storage/disk/node_storage.h"

// Test-local syscall fault: perform the real barrier, then report an uncertain
// result at one selected boundary. No production fault hooks or skipped IO.
namespace {
std::atomic<unsigned> a5_sync_countdown{0};
std::shared_ptr<std::function<bool()>> s2_sync_observer;
std::atomic<unsigned> a5_sync_faults{0};
struct A5SyncGateState {
  std::mutex mutex_;
  std::condition_variable changed_;
  bool entered_{false}, released_{false};
};
std::shared_ptr<A5SyncGateState> a5_sync_gate;
class A5SyncGate {
 public:
  A5SyncGate() { std::atomic_store(&a5_sync_gate, state_); }
  ~A5SyncGate() { Release(); }
  auto Entered() -> bool {
    std::unique_lock lock(state_->mutex_);
    return state_->changed_.wait_for(lock, std::chrono::seconds(2), [&] { return state_->entered_; });
  }
  void Release() {
    std::atomic_store(&a5_sync_gate, std::shared_ptr<A5SyncGateState>{});
    std::lock_guard lock(state_->mutex_);
    state_->released_ = true;
    state_->changed_.notify_all();
  }
 private:
  std::shared_ptr<A5SyncGateState> state_{std::make_shared<A5SyncGateState>()};
};
}
extern "C" auto fdatasync(int fd) -> int {
  const auto result = static_cast<int>(syscall(SYS_fdatasync, fd));
  if (auto gate = std::atomic_exchange(&a5_sync_gate, std::shared_ptr<A5SyncGateState>{})) {
    std::unique_lock lock(gate->mutex_);
    gate->entered_ = true;
    gate->changed_.notify_all();
    gate->changed_.wait(lock, [&] { return gate->released_; });
  }
  if (auto observer = std::atomic_load(&s2_sync_observer); observer && (*observer)()) {
    a5_sync_faults.fetch_add(1);
    errno = EIO;
    return -1;
  }
  auto left = a5_sync_countdown.load();
  while (left != 0 && !a5_sync_countdown.compare_exchange_weak(left, left - 1)) {}
  if (left == 1) {
    a5_sync_faults.fetch_add(1);
    errno = EIO;
    return -1;
  }
  return result;
}

namespace bustub {
class SnapshotStoreTestPeer {
 public:
  static auto Receiving(SnapshotStore &store) -> bool { return store.object_->download_.has_value(); }
  static auto Invalidated(SnapshotStore &store) -> bool {
    return store.object_->download_ && store.object_->download_->invalidated_;
  }
  static auto HalfComplete(SnapshotStore &store) -> bool {
    const auto &d = store.object_->download_;
    return d && d->received_ == d->body_.info_.payload_size_ && !d->complete_;
  }
  static auto Body(SnapshotStore &store) -> uint64_t { return store.object_->download_->body_.object_; }
  static auto Scratch(SnapshotStore &store) -> uint64_t { return store.object_->download_->delta_->scratch_; }
};
class RaftObjectStorageTestPeer {
 public:
  using TryCommitResult = RaftObjectStorage::TryCommitResult;
  using TrySubmission = RaftObjectStorage::TrySubmission;
  static auto Candidate(RaftObjectStorage &store) -> uint64_t { return store.Candidate(2); }
  static void Retire(RaftObjectStorage &store, uint64_t object) { store.RetireOrDefer(object, 2); }
  static auto CandidateFullRetries(RaftObjectStorage &store) -> size_t {
    return store.candidate_full_retries_.load();
  }
  static void QuotaLimit(RaftObjectStorage &store, size_t limit) { store.options_.max_owned_objects_ = limit; }
  static void AppendBody(RaftObjectStorage &store, uint64_t object, size_t bytes) {
    store.Append(object, std::vector<std::byte>(bytes, std::byte{7}));
  }
  static auto Owned(RaftObjectStorage &store) -> size_t { return store.owned_objects_.load(); }
  static auto DeferredCount(RaftObjectStorage &store) -> size_t { return store.DeferredCount(); }
  static auto LogTurn(RaftObjectStorage &store) -> bool { return store.log_turn_; }
  static auto GcCursor(RaftObjectStorage &store) -> uint64_t { return store.gc_cursor_; }
  static auto RecordedError(RaftObjectStorage &store) -> std::exception_ptr { return store.RecordedError(); }
  static auto InFlightTryCommits(RaftObjectStorage &store) -> size_t { return store.in_flight_try_commits_.load(); }
  static auto InFlightMetadataWaits(RaftObjectStorage &store) -> size_t {
    return store.in_flight_metadata_waits_.load();
  }
  static auto TryCommitDetailed(RaftObjectStorage &store, ObjectTransaction tx) -> TrySubmission {
    return store.TryCommitDetailed(std::move(tx));
  }
  static auto Key(RaftObjectStorage &store, uint64_t object) -> ObjectKey { return store.Key(object); }
  static auto Own(RaftObjectStorage &store, uint64_t object, uint64_t kind, uint64_t status)
      -> ObjectControlMutation {
    return store.Own(object, kind, status);
  }
  static auto TryCandidate(RaftObjectStorage &store) -> std::optional<uint64_t> { return store.TryCandidate(1); }
  static auto TryAppend(RaftObjectStorage &store, uint64_t object, const std::vector<std::byte> &bytes, size_t &offset)
      -> bool {
    return store.TryAppend(object, bytes, offset) == RaftObjectStorage::TryCommitResult::Durable;
  }
  static auto AllocationLock(RaftObjectStorage &store) -> std::unique_lock<std::mutex> {
    return std::unique_lock(store.allocation_mutex_);
  }
  static auto Log(RaftObjectStorage &store) -> std::shared_ptr<ObjectLogStore> { return store.log_.lock(); }
  static auto NextObject(RaftObjectStorage &store) -> uint64_t { return store.next_object_; }
  static void Chunk(RaftObjectStorage &store, uint64_t bytes) { store.options_.io_chunk_bytes_ = bytes; }
};
class ObjectLogStoreTestPeer {
 public:
  static auto ReadAll(ObjectLogStore &log) -> std::vector<ReplicatedLogEntry> {
    std::lock_guard lock(*log.mutex_);
    return log.Entries(log.base_ + 1, log.Last());
  }
  static void PublishProbe(ObjectLogStore &log, size_t segments, bool *started) {
    std::vector<ObjectLogStore::Segment> next;
    for (size_t n = 0; n < segments; ++n) next.push_back({16 + n, 0, 1});
    log.Publish(std::move(next), {}, 0, 0, started);
  }
  static auto Blocked(ObjectLogStore &log) -> bool { return log.relocation_blocked_epoch_.has_value(); }
  static auto Partial(ObjectLogStore &log) -> bool { return log.relocation_had_partial_write_; }
  static auto Backoff(ObjectLogStore &log) -> std::chrono::milliseconds { return log.relocation_backoff_; }
  static auto Active(ObjectLogStore &log) -> bool { return log.cleaning_ != nullptr; }
  static void HoldRetry(ObjectLogStore &log) {
    log.relocation_retry_after_ = std::chrono::steady_clock::time_point::max();
  }
  static void ExpireRetry(ObjectLogStore &log) { log.relocation_retry_after_ = {}; }
};
class RaftNodeTestPeer {
 public:
  static void Transport(RaftNode &node, std::shared_ptr<RaftTransport> transport) {
    node.transport_ = std::move(transport);
  }
  static auto IncomingDelta(RaftNode &node) -> bool { return node.incoming_delta_.has_value(); }
  static auto Snapshots(RaftNode &node) -> SnapshotStore & { return *node.snapshot_store_; }
  static void ThrowingPoll(RaftNode &node) {
    int calls = 0;
    node.poll_work_ = [&] {
      if (++calls == 1) throw std::bad_alloc();
      return calls == 3;
    };
    EXPECT_THROW(node.Poll(), std::bad_alloc);
    node.Poll();
    EXPECT_EQ(calls, 2);
    node.Poll();
    EXPECT_EQ(calls, 3);
    EXPECT_FALSE(node.poll_work_);
  }
};
class DistributedNodeTestPeer {
 public:
  static void Transport(DistributedNode &node, std::shared_ptr<RaftTransport> transport) {
    std::lock_guard lock(node.mutex_);
    RaftNodeTestPeer::Transport(*node.raft_node_, std::move(transport));
  }
  static void Receive(DistributedNode &node, const RaftMessage &message) {
    std::lock_guard lock(node.mutex_);
    node.raft_node_->Receive(2, message);
  }
  static auto Idle(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return !node.raft_node_->Busy();
  }
  static auto IncomingDelta(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return RaftNodeTestPeer::IncomingDelta(*node.raft_node_);
  }
  static auto Storage(DistributedNode &node) -> std::shared_ptr<NodeStorage> { return node.local_storage_; }
  static auto Objects(DistributedNode &node) -> std::shared_ptr<RaftObjectStorage> { return node.object_storage_; }
  static auto StateMachine(DistributedNode &node) -> BusTubRaftStateMachine & { return *node.state_machine_; }
  static auto FatalError(DistributedNode &node) -> std::exception_ptr {
    std::lock_guard lock(node.mutex_);
    return node.fatal_error_;
  }
  static auto RequestSnapshot(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.raft_node_->CreateSnapshot();
  }
  static auto SnapshotFinished(DistributedNode &node, uint64_t index) -> bool {
    std::lock_guard lock(node.mutex_);
    const auto snapshot = node.raft_node_->LatestSnapshot();
    return !node.raft_node_->SnapshotInProgress() && snapshot && snapshot->last_included_index_ >= index;
  }
  static auto QuotaDeferred(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.raft_node_->SnapshotQuotaDeferred();
  }
  static auto SnapshotDraining(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.snapshot_draining_;
  }
  static void SnapshotThreshold(DistributedNode &node, uint64_t threshold) {
    std::lock_guard lock(node.mutex_);
    node.config_.snapshot_threshold_entries_ = threshold;
  }
  static auto SnapshotBuilding(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.raft_node_->SnapshotInProgress();
  }
  static auto ProtocolStopped(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.raft_node_->Role() == RaftRole::STOPPED;
  }
  static auto LockIdle(DistributedNode &node) -> std::unique_lock<std::mutex> {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (;;) {
      std::unique_lock lock(node.mutex_);
      if (!node.raft_node_->Busy()) return lock;
      lock.unlock();
      if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("Raft did not become idle");
      std::this_thread::yield();
    }
  }
  static auto RequestSnapshotLocked(DistributedNode &node) -> bool { return node.raft_node_->CreateSnapshot(); }
  static void NestedDrain(DistributedNode &node) { node.raft_node_->Drain(); }
  static auto Snapshots(DistributedNode &node) -> SnapshotStore & {
    return RaftNodeTestPeer::Snapshots(*node.raft_node_);
  }
  static void ExpiredRead(DistributedNode &node) {
    node.running_ = true;
    DistributedNode::RequestState state;
    state.start_ -= std::chrono::milliseconds(node.config_.client_timeout_ms_);
    const auto response = node.StepRequest(ClientReadRequestV1{9, ClientReadConsistency::STALE, "SELECT 1;"}, state);
    ASSERT_TRUE(response);
    EXPECT_EQ(response->status_, ClientResponseStatus::TIMEOUT);
    EXPECT_FALSE(state.read_);
    node.Stop();
  }
  static void FullSlots(DistributedNode &node) {
    node.running_ = true;  // Drive the protocol explicitly, without racing TickLoop.
    for (uint64_t i = 0; i < 8; ++i) {
      auto active = std::make_shared<DistributedNode::ActiveWrite>();
      active->work_ = node.raft_node_->BusinessTasks().Submit(0, true, [] {
        return DistributedNode::WriteWork{DistributedNode::WriteWork::Phase::RESULT};
      });
      ASSERT_TRUE(active->work_);
      node.writes_[i] = std::move(active);
    }
    node.raft_node_->BusinessTasks().Drain();
    node.raft_node_->Receive(2, AppendEntriesRequest{1, 2, 1, 0, 0, {{1, 1, 1, EntryType::NOOP, {}}}, 1, std::nullopt});
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (node.raft_node_->CommitIndex() != 1 && std::chrono::steady_clock::now() < deadline) {
      node.raft_node_->Poll();
      std::this_thread::yield();
    }
    EXPECT_EQ(node.raft_node_->CommitIndex(), 1);
    EXPECT_EQ(node.raft_node_->PublishedAppliedIndex(), 0);
    node.Stop();  // Before the fix, Apply can never acquire its result permit.
    EXPECT_EQ(node.raft_node_->PublishedAppliedIndex(), 1);
    EXPECT_TRUE(node.writes_.empty());
    EXPECT_FALSE(node.fatal_error_);
    RaftNodeTestPeer::ThrowingPoll(*node.raft_node_);
  }
};
namespace {
struct DeviceFixture {
  std::filesystem::path root;
  cli::StorageConfig config;
  DeviceFixture()
      : config(cli::ReadStorageConfig(std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
                                      "docs/storage_redesign/node-storage.example.conf")) {
    auto pattern = (std::filesystem::temp_directory_path() / "bustub-final-fixes-XXXXXX").string();
    std::vector<char> path(pattern.begin(), pattern.end());
    path.push_back(0);
    const auto *created = mkdtemp(path.data());
    if (!created) throw std::runtime_error("cannot create test workspace");
    root = created;
    config.deployment_.storage_.device_path_ = root / "node.device";
    { std::ofstream out(config.deployment_.storage_.device_path_, std::ios::binary); }
    std::filesystem::resize_file(config.deployment_.storage_.device_path_, config.layout_.capacity_);
    // Deterministic foreground contract tests; background GC is exercised by P3.
    auto &tx = *config.deployment_.storage_.transactions_;
    tx.gc_interval_ = std::chrono::hours(1);
    tx.integrity_scan_ = false;
    tx.metadata_writeback_pages_ = 0;
    tx.metadata_checkpoint_rounds_ = 0;
  }
  ~DeviceFixture() { std::filesystem::remove_all(root); }
};
void Durable(const JournalResult &result) {
  if (result.error_) std::rethrow_exception(result.error_);
  ASSERT_EQ(result.outcome_, JournalOutcome::Durable);
}
auto OpenStorage(DeviceFixture &f) -> std::shared_ptr<NodeStorage> {
  auto storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
  storage->Create(f.config.layout_);
  const auto space = storage->CreateObjectSpace(storage->Objects());
  Durable(space.result_);
  return storage;
}
void ApplySql(BusTubRaftStateMachine &machine, uint64_t index, const std::string &sql) {
  const auto command = machine.PrepareSql(sql, 71, index, ComputeWriteIntentFingerprintV1(sql));
  machine.ValidateProposal(command);
  machine.Apply({1, index, 3, EntryType::COMMAND_BATCH, CommandBatchCodec::Encode(command)});
}
}  // namespace

namespace {
using P3Turnover = p3_diagnostic::Turnover;
constexpr uint64_t P3_SECOND = P3Turnover::SEC;

struct CloseP3Artifact {
  void operator()(FILE *file) const { std::fclose(file); }
};

auto ReadTurnoverArtifact(FILE *file) -> std::string {
  std::rewind(file);
  std::array<char, 8193> buffer{};
  const auto size = std::fread(buffer.data(), 1, buffer.size(), file);
  EXPECT_LT(size, buffer.size());
  return {buffer.data(), size};
}

// Retain the exact same production-independent native observer as the bridge.
// Feed equal-rate windows (except where intentionally reduced) and no sleeps.
void P3Window(P3Turnover &observer, uint64_t start, uint64_t count, uint64_t &request, bool slow = false) {
  for (uint64_t i = 0; i < count; ++i) {
    const auto at = start + (i + 1) * 19 * P3_SECOND / (count + 1);
    ++request;
    observer.Accept(at, request, request);
    observer.Dequeue(at + 100, request);
    observer.Return(at + 200, request, true);
    observer.Confirm(at + 300, request, slow && i + 3 >= count ? P3_SECOND : P3_SECOND / 100);
  }
  observer.Tick(start + 20 * P3_SECOND);
}
}  // namespace

TEST(FinalPerformanceTest, P3AbsoluteAndTailTriggersDoNotRequireRelativeRegression) {
  for (auto trigger : {"absolute_throughput", "p99_1s", "relative_throughput"}) {
    SCOPED_TRACE(trigger);
    const auto absolute = std::string_view(trigger) == "absolute_throughput";
    const auto tail = std::string_view(trigger) == "p99_1s";
    const auto baseline = absolute ? 120 : tail ? 140 : 400;
    const auto degraded = absolute ? 80 : tail ? 140 : 150;
    std::unique_ptr<FILE, CloseP3Artifact> file(std::tmpfile());
    ASSERT_NE(file, nullptr);
    P3Turnover observer(fileno(file.get()));
    observer.Tick(30 * P3_SECOND);  // Prepare is entirely inactive.
    EXPECT_TRUE(ReadTurnoverArtifact(file.get()).empty());
    observer.Active(40 * P3_SECOND);
    uint64_t request = 0;
    P3Window(observer, 40 * P3_SECOND, 120, request);  // Excluded warmup.
    for (uint64_t i = 0; i < 7; ++i) {
      P3Window(observer, (60 + 20 * i) * P3_SECOND, baseline, request);
    }
    P3Window(observer, 200 * P3_SECOND, degraded, request, tail);
    EXPECT_TRUE(ReadTurnoverArtifact(file.get()).empty());
    P3Window(observer, 220 * P3_SECOND, degraded, request, tail);
    const auto artifact = ReadTurnoverArtifact(file.get());
    EXPECT_THAT(artifact, ::testing::HasSubstr(std::string("\"trigger\":\"") + trigger + "\""));
    EXPECT_THAT(artifact, ::testing::HasSubstr("\"baseline_twice_completed_per_20s\":" + std::to_string(2 * baseline)));
    EXPECT_EQ(std::count(artifact.begin(), artifact.end(), '\n'), 1);
    EXPECT_THAT(artifact, ::testing::HasSubstr("\"in_flight\":null"));
    const auto count_samples = [](std::string_view section) {
      size_t count = 0;
      for (size_t at = 0; (at = section.find("\"request_id\":", at)) != std::string_view::npos; ++at) {
        ++count;
      }
      return count;
    };
    const auto normal_pos = artifact.find("\"normal\":[");
    const auto slow_pos = artifact.find("\"slow\":[");
    const auto in_flight_pos = artifact.find("\"in_flight\":");
    ASSERT_LT(normal_pos, slow_pos);
    ASSERT_LT(slow_pos, in_flight_pos);
    EXPECT_EQ(count_samples(std::string_view(artifact).substr(normal_pos, slow_pos - normal_pos)), 4);
    EXPECT_EQ(count_samples(std::string_view(artifact).substr(slow_pos, in_flight_pos - slow_pos)), 8);
    observer.Tick(250 * P3_SECOND);
    EXPECT_EQ(ReadTurnoverArtifact(file.get()), artifact);
  }
}

TEST(FinalPerformanceTest, P3NoCompletionInFlightTriggerIsBoundedAndDoesNotRearm) {
  std::unique_ptr<FILE, CloseP3Artifact> file(std::tmpfile());
  ASSERT_NE(file, nullptr);
  P3DiagnosticSelection selected{};
  P3Turnover observer(fileno(file.get()), &selected);
  observer.Active(P3_SECOND);
  observer.Idle(2 * P3_SECOND);
  observer.Accept(3 * P3_SECOND, 1, 1);
  observer.Tick(31 * P3_SECOND);  // Verification/idle must not accumulate low windows.
  EXPECT_TRUE(ReadTurnoverArtifact(file.get()).empty());
  observer.Active(32 * P3_SECOND);
  observer.Accept(33 * P3_SECOND, 17, 2);
  observer.Dequeue(34 * P3_SECOND, 2);
  observer.Tick(38 * P3_SECOND - 1);
  EXPECT_TRUE(ReadTurnoverArtifact(file.get()).empty());
  observer.Tick(38 * P3_SECOND);
  const auto artifact = ReadTurnoverArtifact(file.get());
  ASSERT_TRUE(selected.Ready());
  EXPECT_EQ(selected.client_, 100);
  EXPECT_EQ(selected.in_flight_, 17);
  EXPECT_THAT(artifact, ::testing::HasSubstr("\"client_id\":100"));
  EXPECT_THAT(artifact, ::testing::HasSubstr("\"trigger\":\"in_flight_5s\""));
  EXPECT_THAT(artifact, ::testing::HasSubstr("\"normal\":[],\"slow\":[],\"in_flight\":{\"request_id\":17"));
  EXPECT_THAT(artifact, ::testing::HasSubstr("\"last_stage\":\"bridge_dequeued\""));
  EXPECT_THAT(artifact, ::testing::HasSubstr("\"duration_ns\":5000000000"));
  observer.Return(39 * P3_SECOND, 2, true);
  observer.Confirm(39 * P3_SECOND, 17, 6 * P3_SECOND);
  observer.Tick(100 * P3_SECOND);
  EXPECT_EQ(ReadTurnoverArtifact(file.get()), artifact);
}

TEST(FinalPerformanceTest, P3ServerJoinRequiresUniqueWinningTuple) {
  P3DiagnosticSelection selector{};
  selector.client_ = P3DiagnosticSelection::CLIENT;
  selector.normal_[0] = {17, 2, 31, 4};
  selector.in_flight_ = 18;
  selector.Publish();

  const auto capture = [&](uint64_t node, bool ambiguous, uint64_t active = 18) {
    std::unique_ptr<FILE, CloseP3Artifact> file(std::tmpfile());
    EXPECT_NE(file, nullptr);
    NodePerformanceDiagnostic recorder;
    RaftDiagnosticTimings timings;
    const auto append = timings.Begin(RaftDiagnosticTimings::Api::Append, 30, 32, 4);
    timings.End(RaftDiagnosticTimings::Api::Append, append);
    timings.Begin(RaftDiagnosticTimings::Api::Apply, 33, 33, 4);
    EXPECT_NE(timings.CopyRecorded(31, 4).append_.end_, 0);
    EXPECT_EQ(timings.CopyRecorded(31, 5).append_.begin_, 0);
    EXPECT_NE(timings.CopyRecorded(33, 4).apply_.begin_, 0);
    EXPECT_EQ(timings.CopyRecorded(33, 4).apply_.end_, 0);
    const auto sample = [&](uint64_t index, uint64_t term, uint64_t accepted) {
      NodeWriteSample write{P3DiagnosticSelection::CLIENT, 17, accepted};
      write.index_ = index;
      write.entry_term_ = term;
      write.timings_ = timings.CopyRecorded(index, term);
      recorder.Complete(write, true);
    };
    sample(31, 4, 42);  // Exact claimed node, entry index and term.
    sample(32, 4, 43);  // Same client/request, wrong index.
    sample(31, 5, 44);  // Same client/request, wrong term.
    if (ambiguous) sample(31, 4, 45);
    NodeWriteSample inflight{P3DiagnosticSelection::CLIENT, active, 46};
    inflight.sampled_ = 47;
    inflight.index_ = 33;
    inflight.entry_term_ = 4;
    inflight.stage_ = "sql_work_outstanding";
    recorder.Observe(inflight, "none_observed");
    EXPECT_TRUE(recorder.Dump(fileno(file.get()), node, selector, &timings, "export_share", 33));
    return ReadTurnoverArtifact(file.get());
  };
  const auto matched = capture(2, false);
  EXPECT_THAT(matched, ::testing::HasSubstr("\"snapshot_phase\":\"export_share\",\"snapshot_index\":33"));
  EXPECT_THAT(matched, ::testing::HasSubstr("\"accepted_ns\":42"));
  EXPECT_THAT(matched, ::testing::HasSubstr(
      "\"local_append_api_batch\":{\"first_index\":30,\"last_index\":32,\"term\":4"));
  EXPECT_THAT(matched, ::testing::HasSubstr(
      "\"state_machine_apply_api\":{\"first_index\":33,\"last_index\":33,\"term\":4"));
  EXPECT_THAT(matched, ::testing::HasSubstr("\"end_ns\":null},\"quorum_wait_ns\":null"));
  EXPECT_THAT(matched, ::testing::HasSubstr(
      "\"last_observed_inflight\":{\"scope\":\"logical_write\",\"node_id\":2,\"client\":100,"
      "\"request\":18,\"accepted_ns\":46,\"observed_at_ns\":47"));
  EXPECT_THAT(capture(2, false, 19), ::testing::HasSubstr(
      "\"last_observed_inflight\":{\"request\":18,\"server_sample\":null}"));
  EXPECT_THAT(matched, ::testing::Not(::testing::HasSubstr("\"accepted_ns\":43")));
  EXPECT_THAT(matched, ::testing::Not(::testing::HasSubstr("\"accepted_ns\":44")));
  EXPECT_THAT(capture(1, false), ::testing::HasSubstr("\"request\":17,\"server_sample\":null"));
  EXPECT_THAT(capture(2, true), ::testing::HasSubstr("\"request\":17,\"server_sample\":null"));
}

TEST(FinalPerformanceTest, ObjectRecoveryCandidatePreservesSuffixAndRejectsWrongBase) {
  DeviceFixture f;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  const std::vector<ReplicatedLogEntry> entries{
      {1, 1, 3, EntryType::KV_COMMAND, std::vector<std::byte>(8197, std::byte{0x5a})},
      {1, 2, 4, EntryType::KV_COMMAND, std::vector<std::byte>(113, std::byte{0x93})}};
  auto log = LogStore::OpenObjects(objects, 0, 0, 0);
  log->Append(entries);
  log->AdvanceCommittedIndex(2);
  log.reset();
  auto wrong = LogStore::ProbeObjects(objects, 2);
  EXPECT_THROW(LogStore::OpenObjects(std::move(wrong), 0, 9), std::runtime_error);
  auto stable = StableStore::OpenObjects(objects);
  stable->Update(4, std::nullopt, 2);
  stable.reset();
  // Preparation is independent of the FSM and must not apply anything.
  auto prepared = PrepareRaftStores(objects);
  auto machine = std::make_shared<KvStateMachine>();
  const auto probe = prepared.log_->RecoveryProbe(0, 2);
  EXPECT_EQ(probe.last_log_index_, 2);
  EXPECT_EQ(probe.latest_boundary_term_, 4);
  auto recovered = RecoverRaftPersistentState(objects, machine, std::move(prepared));
  EXPECT_EQ(machine->LastApplied(), 0);
  EXPECT_EQ(recovered.stable_store_->State().commit_index_, 2);
  EXPECT_EQ(recovered.log_store_->Entries(1, 2), entries);
  recovered = {};
  objects.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, CapturedSnapshotSurvivesLaterApplyAndRestoresItsOwnSessionBoundary) {
  DeviceFixture f;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  auto files = std::make_shared<PosixDurableStorage>();
  auto left_directory = NodeDirectory::Open(f.root / "left", files);
  auto right_directory = NodeDirectory::Open(f.root / "right", files);
  auto cache = f.config.deployment_.pages_->cache_;
  auto left = BusTubRaftStateMachine::OpenObjectPages(left_directory.get(), files, 64,
                                                      {storage, {256, {f.config.deployment_.space_, 5}}, cache});
  auto right = BusTubRaftStateMachine::OpenObjectPages(right_directory.get(), files, 64,
                                                       {storage, {256, {f.config.deployment_.space_, 6}}, cache});
  ApplySql(*left, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));");
  ApplySql(*left, 2, "INSERT INTO accounts VALUES (7, 'before');");
  auto capture = snapshots->PrepareCapture(2, 3, *left);
  ASSERT_TRUE(capture);
  // Deterministic interleaving: do not even begin the expensive build until
  // the active state has changed. No timing sleeps or production test gates.
  ApplySql(*left, 3, "UPDATE accounts SET name = 'after' WHERE id = 7;");
  capture->build_();
  EXPECT_FALSE(snapshots->Latest());  // Complete candidate is not published.
  const auto snapshot = capture->publish_();
  capture.reset();
  right->LoadSnapshot(snapshots->Input(snapshot), 2);
  EXPECT_EQ(ClientQueryResultCodec::Decode(right->ExecuteReadSql("SELECT name FROM accounts;", 2).payload_).rows_,
            (std::vector<std::vector<std::string>>{{"before"}}));
  EXPECT_EQ(ClientQueryResultCodec::Decode(left->ExecuteReadSql("SELECT name FROM accounts;", 3).payload_).rows_,
            (std::vector<std::vector<std::string>>{{"after"}}));
  const auto sql = "INSERT INTO accounts VALUES (7, 'before');";
  EXPECT_EQ(right->ClassifyRequest(71, 2, ComputeWriteIntentFingerprintV1(sql)), RequestDisposition::RETRY_LAST);
  EXPECT_EQ(right->LastApplied(), 2);
  ApplySql(*right, 3, "UPDATE accounts SET name = 'suffix' WHERE id = 7;");
  EXPECT_EQ(ClientQueryResultCodec::Decode(right->ExecuteReadSql("SELECT name FROM accounts;", 3).payload_).rows_,
            (std::vector<std::vector<std::string>>{{"suffix"}}));
  right.reset();
  left.reset();
  snapshots.reset();
  objects.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, FailedPartialApplyCannotPublishCheckpointOrSnapshot) {
  DeviceFixture f;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "business", files);
  const ObjectKey registry{f.config.deployment_.space_, 5};
  const auto cache = f.config.deployment_.pages_->cache_;
  auto machine = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, {storage, {256, registry}, cache});
  ApplySql(*machine, 1, "CREATE TABLE accounts(id int PRIMARY KEY, balance int);");
  const std::string insert = "INSERT INTO accounts VALUES (1, 100), (2, 200);";
  ApplySql(*machine, 2, insert);
  ASSERT_TRUE(machine->RequestCheckpoint(2, 3));
  machine->DrainCheckpoint();
  ASSERT_EQ(machine->PollCheckpoint(), 2);
  const auto recovery_root = storage->Objects().Control(registry, 0);
  ASSERT_TRUE(recovery_root);
  machine->Apply({1, 3, 3, EntryType::NOOP, {}});
  const std::string update = "UPDATE accounts SET balance = balance - 10;";
  auto batch = machine->PrepareSql(update, 71, 3, ComputeWriteIntentFingerprintV1(update));
  ASSERT_EQ(batch.commands_.size(), 2);
  ASSERT_TRUE(std::holds_alternative<UpdateRowCommand>(batch.commands_[0]));
  ASSERT_TRUE(std::holds_alternative<UpdateRowCommand>(batch.commands_[1]));
  ASSERT_FALSE(std::get<UpdateRowCommand>(batch.commands_[0]).primary_key_ ==
               std::get<UpdateRowCommand>(batch.commands_[1]).primary_key_);
  ASSERT_NO_THROW(machine->ValidateProposal(batch));
  // Force a real old-value failure AFTER the first row changes, without a
  // production hook. This intentionally invalid batch is not a valid replay
  // suffix: the contract here is rejection of poisoned recovery candidates.
  std::get<UpdateRowCommand>(batch.commands_[1]).expected_old_commit_ts_++;
  const ReplicatedLogEntry failed_entry{1, 4, 3, EntryType::COMMAND_BATCH, CommandBatchCodec::Encode(batch)};
  ASSERT_THAT([&] { machine->Apply(failed_entry); },
              testing::ThrowsMessage<std::runtime_error>("committed UPDATE old-row precondition mismatch"));
  // A stopped FSM must not expose its partial mutation through a business read.
  EXPECT_THAT([&] { machine->GetRow(0, PrimaryKeyCodecV1::EncodeInteger(1)); },
              testing::ThrowsMessage<std::runtime_error>("BusTub state machine is fail-stopped"));
  EXPECT_EQ(machine->LastApplied(), 3);
  EXPECT_EQ(machine->PublishedAppliedIndex(), 3);
  EXPECT_EQ(machine->ClassifyRequest(71, 3, ComputeWriteIntentFingerprintV1(update)), RequestDisposition::NEW_REQUEST);
  EXPECT_THAT(
      [&] { snapshots->PrepareCapture(3, 3, *machine); },
      testing::ThrowsMessage<std::runtime_error>("cannot capture checkpoint from a fail-stopped state machine"));
  EXPECT_FALSE(snapshots->Latest());
  // The worker flushes active dirty pages before capture. Even if those bytes
  // reach Data, failure must leave the published checkpoint mapping unchanged.
  ASSERT_TRUE(machine->RequestCheckpoint(3, 3));
  EXPECT_THAT([&] { machine->DrainCheckpoint(); }, testing::ThrowsMessage<std::runtime_error>(
                                                       "cannot capture checkpoint from a fail-stopped state machine"));
  EXPECT_EQ(storage->Objects().Control(registry, 0), recovery_root);
  machine.reset();
  snapshots.reset();
  objects.reset();
  storage->Close();

  storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
  storage->Open();
  machine = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, {storage, {256, registry}, cache});
  ASSERT_TRUE(machine->LocalRecoveryPoint());
  EXPECT_EQ(machine->LocalRecoveryPoint()->index_, 2);
  EXPECT_EQ(ClientQueryResultCodec::Decode(
                machine->ExecuteReadSql("SELECT id, balance FROM accounts ORDER BY id;", 2).payload_)
                .rows_,
            (std::vector<std::vector<std::string>>{{"1", "100"}, {"2", "200"}}));
  EXPECT_EQ(machine->ClassifyRequest(71, 2, ComputeWriteIntentFingerprintV1(insert)), RequestDisposition::RETRY_LAST);
  EXPECT_EQ(machine->ClassifyRequest(71, 3, ComputeWriteIntentFingerprintV1(update)), RequestDisposition::NEW_REQUEST);
  machine.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, UnpublishedObjectSnapshotCannotReplaceRecoveryBaseOrCommittedSuffix) {
  for (bool complete : {false, true}) {
    SCOPED_TRACE(complete ? "complete but unpublished" : "partial download");
    DeviceFixture f;
    auto storage = OpenStorage(f);
    auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    auto log = LogStore::OpenObjects(objects, 0, 0, 0);
    auto stable = StableStore::OpenObjects(objects);
    auto snapshots = SnapshotStore::OpenObjects(objects);
    const ReplicatedLogEntry first{1, 1, 3, EntryType::KV_COMMAND,
                                   KvCommandCodec::Encode({1, KvOperation::PUT, "balance", "100"})};
    const ReplicatedLogEntry second{1, 2, 3, EntryType::KV_COMMAND,
                                    KvCommandCodec::Encode({1, KvOperation::PUT, "balance", "90"})};
    log->Append({first, second});
    log->AdvanceCommittedIndex(2);
    stable->Update(3, std::nullopt, 2);
    KvStateMachine source;
    source.Apply(first);
    const auto published = snapshots->Capture(1, 3, source);
    source.Apply(second);
    for (uint64_t index = 3; index <= 5; ++index) {
      source.Apply({1, index, 4, EntryType::KV_COMMAND,
                    KvCommandCodec::Encode({1, KvOperation::PUT, "future-" + std::to_string(index),
                                            std::string(4096, static_cast<char>('a' + index))})});
    }
    const auto bytes = source.CreateSnapshot();
    const auto middle = bytes.size() / 2;
    const auto crc = Crc32c(bytes);
    EXPECT_EQ(
        snapshots
            ->StageChunk({"incoming-five", 5, 4, 0, bytes.size(), crc, false, {bytes.begin(), bytes.begin() + middle}})
            .status_,
        SnapshotStageStatus::IN_PROGRESS);
    if (complete) {
      EXPECT_EQ(snapshots
                    ->StageChunk(
                        {"incoming-five", 5, 4, middle, bytes.size(), crc, true, {bytes.begin() + middle, bytes.end()}})
                    .status_,
                SnapshotStageStatus::COMPLETE);
    }
    ASSERT_TRUE(snapshots->Latest());
    EXPECT_EQ(snapshots->Latest()->snapshot_id_, published.snapshot_id_);
    snapshots.reset();
    stable.reset();
    log.reset();
    objects.reset();
    storage->Close();
    storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
    storage->Open();
    objects = RaftObjectStorage::Open(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    auto machine = std::make_shared<KvStateMachine>();
    auto recovered = RecoverRaftPersistentState(objects, machine);
    ASSERT_TRUE(recovered.snapshot_store_->Latest());
    EXPECT_EQ(recovered.snapshot_store_->Latest()->snapshot_id_, published.snapshot_id_);
    EXPECT_FALSE(recovered.snapshot_store_->Staged("incoming-five"));
    {
      auto transport = std::make_shared<InMemoryRaftTransport>();
      RaftNode node(RaftNodeConfig{1, {1, 2, 3}, 100, 300, 50, "object-recovery"}, transport,
                    std::move(recovered.stable_store_), std::move(recovered.log_store_), machine,
                    std::move(recovered.snapshot_store_));
      EXPECT_EQ(node.CommitIndex(), 2);
      EXPECT_EQ(node.PublishedAppliedIndex(), 2);
      EXPECT_EQ(machine->Get("balance"), "90");
      EXPECT_FALSE(machine->Get("future-3"));
    }
    objects.reset();
    storage->Close();
  }
}

TEST(FinalPerformanceTest, ObjectProcessCrashRecoversVoteBusinessResultAndOnlyCommittedAck) {
  // fork occurs before any storage/worker is opened in the parent. _exit skips
  // every destructor/Close: this is a process crash, not a torn-device-write model.
  for (const bool commit_ack : {false, true}) {
    SCOPED_TRACE(commit_ack);
    DeviceFixture f;
    const auto pid = fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      try {
        auto storage = OpenStorage(f);
        auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
        auto log = LogStore::OpenObjects(objects, 0, 0, 0);
        auto stable = StableStore::OpenObjects(objects);
        stable->Update(5, 2, 0);  // Vote has returned durable before the process disappears.
        auto files = std::make_shared<PosixDurableStorage>();
        auto directory = NodeDirectory::Open(f.root / "business", files);
        auto machine = BusTubRaftStateMachine::OpenObjectPages(
            directory.get(), files, 64,
            {storage, {256, {f.config.deployment_.space_, 5}}, f.config.deployment_.pages_->cache_});
        const auto apply = [&](uint64_t index, const std::string &sql) {
          auto batch = machine->PrepareSql(sql, 71, index, ComputeWriteIntentFingerprintV1(sql));
          batch.format_version_ = 3;
          machine->ValidateProposal(batch);
          const ReplicatedLogEntry entry{1, index, 3, EntryType::COMMAND_BATCH, CommandBatchCodec::Encode(batch)};
          log->Append({entry});
          stable->Update(5, 2, index);
          log->AdvanceCommittedIndex(index);
          machine->Apply(entry);
        };
        apply(1, "CREATE TABLE accounts(id int PRIMARY KEY, balance int);");
        apply(2, "INSERT INTO accounts VALUES (7, 100);");
        if (!machine->RequestCheckpoint(2, 3)) throw std::runtime_error("checkpoint not admitted");
        machine->DrainCheckpoint();
        if (machine->PollCheckpoint() != 2) throw std::runtime_error("checkpoint not published");
        apply(3, "UPDATE accounts SET balance = balance - 10 WHERE id = 7;");
        TransactionCommandBatch ack;
        ack.format_version_ = 3;
        ack.client_id_ = 71;
        ack.request_id_ = 4;
        ack.request_fingerprint_ = ComputeWriteIntentFingerprintV1("session control");
        ack.session_action_ = SessionAction::ACK;
        ack.acknowledged_through_ = 2;
        log->Append({{1, 4, 5, EntryType::COMMAND_BATCH, CommandBatchCodec::Encode(ack)}});
        if (commit_ack) stable->Update(5, 2, 4);
        // The ACK is deliberately not applied, and no new checkpoint is built.
        _exit(0);
      } catch (const std::exception &error) {
        std::fprintf(stderr, "object crash child: %s\n", error.what());
        _exit(70);
      }
    }
    int status = 0;
    ASSERT_EQ(waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    ASSERT_EQ(WEXITSTATUS(status), 0);
    auto storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
    storage->Open();
    auto objects = RaftObjectStorage::Open(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    auto files = std::make_shared<PosixDurableStorage>();
    auto directory = NodeDirectory::Open(f.root / "business", files);
    auto machine = BusTubRaftStateMachine::OpenObjectPages(
        directory.get(), files, 64,
        {storage, {256, {f.config.deployment_.space_, 5}}, f.config.deployment_.pages_->cache_});
    ASSERT_EQ(machine->LastApplied(), 2);
    EXPECT_EQ(
        ClientQueryResultCodec::Decode(machine->ExecuteReadSql("SELECT balance FROM accounts;", 2).payload_).rows_,
        (std::vector<std::vector<std::string>>{{"100"}}));
    auto recovered = RecoverRaftPersistentState(objects, machine);
    auto transport = std::make_shared<InMemoryRaftTransport>();
    {
      SynchronousTestNode node(RaftNodeConfig{1, {1, 2, 3}, 100, 300, 50, "object-crash"}, transport,
                               std::move(recovered.stable_store_), std::move(recovered.log_store_), machine,
                               std::move(recovered.snapshot_store_));
      EXPECT_EQ(node.CurrentTerm(), 5);
      EXPECT_EQ(node.LastLogIndex(), 4);
      EXPECT_EQ(node.CommitIndex(), commit_ack ? 4 : 3);
      EXPECT_EQ(node.PublishedAppliedIndex(), commit_ack ? 4 : 3);
      const auto insert_fp = ComputeWriteIntentFingerprintV1("INSERT INTO accounts VALUES (7, 100);");
      const auto update_fp =
          ComputeWriteIntentFingerprintV1("UPDATE accounts SET balance = balance - 10 WHERE id = 7;");
      EXPECT_EQ(machine->ClassifyRequest(71, 2, insert_fp, true),
                commit_ack ? RequestDisposition::TOO_OLD : RequestDisposition::RETRY_LAST);
      const auto original_result = machine->InspectRequest(71, 3, update_fp, true);
      ASSERT_EQ(original_result.first, RequestDisposition::RETRY_LAST);
      EXPECT_EQ(
          ClientQueryResultCodec::Decode(machine->ExecuteReadSql("SELECT balance FROM accounts;", 3).payload_).rows_,
          (std::vector<std::vector<std::string>>{{"90"}}));
      node.Receive(3, RequestVoteRequest{5, 3, 4, 5});
      auto replies = transport->TakeAll();
      ASSERT_EQ(replies.size(), 1);
      EXPECT_FALSE(std::get<RequestVoteResponse>(replies.front().message_).vote_granted_);
      // A genuine duplicate log entry must reuse request 3's result, not debit again.
      const auto debit = node.Log().EntryAt(3);
      ASSERT_TRUE(debit);
      node.Receive(2, AppendEntriesRequest{
                          5, 2, 20, 4, 5, {{1, 5, 5, EntryType::COMMAND_BATCH, debit->payload_}}, 5, std::nullopt});
      EXPECT_EQ(node.PublishedAppliedIndex(), 5);
      EXPECT_EQ(machine->InspectRequest(71, 3, update_fp, true).second, original_result.second);
      EXPECT_EQ(
          ClientQueryResultCodec::Decode(machine->ExecuteReadSql("SELECT balance FROM accounts;", 5).payload_).rows_,
          (std::vector<std::vector<std::string>>{{"90"}}));
    }
    machine.reset();
    objects.reset();
    storage->Close();
  }
}

TEST(FinalPerformanceTest, SharedSnapshotDeltaRejectsWrongBaseAndOldSessionAndRestoresExactRows) {
  DeviceFixture f;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  const auto receiver_space = storage->CreateObjectSpace(storage->Objects());
  Durable(receiver_space.result_);
  ASSERT_TRUE(receiver_space.space_);
  auto receiver_objects = RaftObjectStorage::Create(storage, *receiver_space.space_, f.config.deployment_.raft_);
  auto receiver = SnapshotStore::OpenObjects(receiver_objects);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "source", files);
  const ObjectKey registry{f.config.deployment_.space_, 5};
  const auto deployment = ObjectPageDeployment{storage, {256, registry}, f.config.deployment_.pages_->cache_};
  auto source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
  ApplySql(*source, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(512));");
  const std::string name(480, 'q');
  std::string insert = "INSERT INTO accounts VALUES ";
  for (int id = 1; id <= 96; ++id) {
    if (id > 1) insert += ",";
    insert += "(" + std::to_string(id) + ",'" + name + "')";
  }
  ApplySql(*source, 2, insert + ";");
  ASSERT_TRUE(source->RequestCheckpoint(2, 3));
  source->DrainCheckpoint();
  ASSERT_EQ(source->PollCheckpoint(), 2);
  source.reset();
  // Reopen the durable checkpoint so unchanged pages share immutable mappings.
  source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
  const auto base = snapshots->Capture(2, 3, *source);
  ApplySql(*source, 3, "UPDATE accounts SET name = 'changed' WHERE id = 1;");
  const auto target = snapshots->Capture(3, 3, *source);
  const auto offer = snapshots->OfferDelta(target);
  ASSERT_TRUE(offer);
  const auto plan = offer->plan_();
  ASSERT_TRUE(plan);  // Exercise REUSE, not a silently accepted full-transfer fallback.
  EXPECT_FALSE(receiver->BeginDelta(target, base, 101));  // No common base yet.
  const auto base_input = snapshots->Input(base);
  for (uint64_t offset = 0; offset < base.payload_size_;) {
    const auto size = std::min<uint64_t>(64 * 1024, base.payload_size_ - offset);
    receiver->StageChunk({base.snapshot_id_, 2, 3, offset, base.payload_size_, base.payload_checksum_,
                          offset + size == base.payload_size_, base_input.Read(offset, size)});
    offset += size;
  }
  receiver->PublishStaged(base.snapshot_id_, true);
  auto wrong_base = base;
  wrong_base.payload_checksum_ ^= 1;
  EXPECT_FALSE(receiver->BeginDelta(target, wrong_base, 101));
  ASSERT_TRUE(receiver->BeginDelta(target, base, 101));
  SnapshotChunk stale;
  for (uint64_t offset = 0; offset < target.payload_size_;) {
    auto chunk = plan->chunk_(offset, 64 * 1024);
    chunk.delta_session_ = 101;
    if (chunk.reuse_) {
      stale = chunk;
      break;
    }
    offset = receiver->StageChunk(chunk).next_offset_;
  }
  ASSERT_TRUE(stale.reuse_);
  receiver->CancelStaged(target.snapshot_id_);
  ASSERT_TRUE(receiver->BeginDelta(target, base, 102));
  EXPECT_THROW(receiver->StageChunk(stale), std::runtime_error);
  uint64_t reused = 0, sent = 0;
  for (uint64_t offset = 0; offset < target.payload_size_;) {
    auto chunk = plan->chunk_(offset, 64 * 1024);
    chunk.delta_session_ = 102;
    if (chunk.reuse_)
      reused += chunk.reuse_->length_;
    else
      sent += chunk.data_.size();
    offset = receiver->StageChunk(chunk).next_offset_;
  }
  EXPECT_GT(reused, 0);
  EXPECT_GT(sent, 0);
  EXPECT_EQ(sent + reused, target.payload_size_);
  const auto received = receiver->PublishStaged(target.snapshot_id_, true);
  EXPECT_EQ(receiver->Input(received).Read(0, received.payload_size_),
            snapshots->Input(target).Read(0, target.payload_size_));
  auto restored_directory = NodeDirectory::Open(f.root / "restored", files);
  auto restored = BusTubRaftStateMachine::OpenObjectPages(
      restored_directory.get(), files, 64,
      {storage, {256, {f.config.deployment_.space_, 6}}, f.config.deployment_.pages_->cache_});
  restored->LoadSnapshot(receiver->Input(received), 3);
  EXPECT_EQ(
      ClientQueryResultCodec::Decode(restored->ExecuteReadSql("SELECT name FROM accounts WHERE id = 1;", 3).payload_)
          .rows_,
      (std::vector<std::vector<std::string>>{{"changed"}}));
  EXPECT_EQ(
      ClientQueryResultCodec::Decode(restored->ExecuteReadSql("SELECT name FROM accounts WHERE id = 96;", 3).payload_)
          .rows_,
      (std::vector<std::vector<std::string>>{{name}}));
  EXPECT_EQ(
      ClientQueryResultCodec::Decode(restored->ExecuteReadSql("SELECT count(*) FROM accounts;", 3).payload_).rows_,
      (std::vector<std::vector<std::string>>{{"96"}}));
  restored.reset();
  source.reset();
  receiver.reset();
  snapshots.reset();
  // Plan/input leases outlive the stores and remain protected until scope exit.
  receiver_objects.reset();
  objects.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, GroupedReclaimSharesDiscoveryAndRechecksPins) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  options.objects_->references_.max_scan_entries_ = 4;
  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  DataAllocator allocator(metadata, options.objects_->allocator_);
  Durable(allocator.Create());
  ObjectMappingStore mapping(allocator, options.objects_->mapping_);
  Durable(mapping.Create());
  ObjectReferenceManager refs(mapping, options.objects_->references_);
  RegionManager regions(bootstrap);
  ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
              options.objects_->max_write_bytes_, options.io_, 0);
  ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});
  const auto space = mapping.CreateSpace(mapping.Read());
  Durable(space.result_);
  const ObjectKey key{*space.space_, 17};
  Durable(mapping.CreateObject(mapping.Read(), key, 0, ObjectSizeMode::Variable));
  std::vector<uint64_t> ids;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  for (uint64_t i = 0; i < 6; ++i) {
    ObjectMutation write{ObjectOperation::Write, key, i * unit, ObjectSizeMode::Variable,
                         std::vector<std::byte>(unit, static_cast<std::byte>(31 + i))};
    write.common_only_ = true;
    ObjectTransaction tx{{std::move(write)}, {}};
    auto accepted = pipeline.Submit(tx);
    ASSERT_EQ(accepted.admission_, IOAdmission::Accepted);
    accepted.ticket_->Wait();
    Durable(accepted.ticket_->Result());
    ids.push_back(mapping.Read().Resolve(key, i * unit, unit).spans_.front().data_->allocation_);
  }
  const auto view = mapping.Read();
  std::optional<ObjectReadLease> pin(refs.ProtectRead(view, key, unit, unit));
  Durable(mapping.Remove(mapping.Read(), key));
  ObjectReclaimCursor cursor;
  refs.BeginReclaim(mapping.Read(), key, ids, &cursor);
  // Six retirement records take two scan rounds at four entries per round.
  EXPECT_TRUE(refs.Reclaim(mapping.Read(), key, ids[0], &cursor).scanning_);
  EXPECT_TRUE(refs.Reclaim(mapping.Read(), key, ids[0], &cursor).scanning_);
  uint64_t released = 0;
  for (size_t i = 0; i < ids.size(); ++i) {
    const auto r = refs.Reclaim(mapping.Read(), key, ids[i], &cursor);
    EXPECT_FALSE(r.scanning_) << "later allocations must reuse the completed discovery";
    if (r.commit_) Durable(*r.commit_);
    EXPECT_EQ(r.released_bytes_, i == 1 ? 0 : unit);
    released += r.released_bytes_;
  }
  EXPECT_EQ(released, 5 * unit);
  pin.reset();
  auto last = refs.Reclaim(mapping.Read(), key, ids[1]);
  ASSERT_TRUE(last.commit_);
  Durable(*last.commit_);
  EXPECT_EQ(last.released_bytes_, unit);
  EXPECT_EQ(allocator.Usage().committed_bytes_, 0);
  auto reused = allocator.Reserve(6 * unit);
  EXPECT_FALSE(reused.Extents().empty());
  pipeline.Close();
}

TEST(FinalPerformanceTest, StopReleasesClientResultsBeforeProtocolDrain) {
  DeviceFixture f;
  DistributedNodeConfig config;
  config.node_id_ = 1;
  config.group_id_ = "shutdown-regression";
  config.data_directory_ = f.root / "raft";
  config.raft_listen_ = {"127.0.0.1", 0};
  config.client_listen_ = {"127.0.0.1", 0};
  config.peers_ = {{2, {{"127.0.0.1", 20002}, {"127.0.0.1", 30002}}},
                   {3, {{"127.0.0.1", 20003}, {"127.0.0.1", 30003}}}};
  auto node = DistributedNode::Open(config);
  DistributedNodeTestPeer::FullSlots(*node);
  DistributedNodeTestPeer::ExpiredRead(*node);
}

TEST(FinalPerformanceTest, PrefetchPressureDoesNotPoisonDemandRead) {
  class BusyPages : public PageStorage {
   public:
    auto MemoryAlignment() const -> size_t override { return 4096; }
    auto MaxBatchPages() const -> size_t override { return 1; }
    auto WriteDomain(page_id_t page) const -> uint64_t override { return page; }
    void EnsurePages(uint64_t) override {}
    void Read(const PageBuffer &buffer) override { std::memset(buffer.data_, 42, BUSTUB_PAGE_SIZE); ++reads_; }
    auto Prefetch(const PageBuffer &, std::function<void(std::exception_ptr)>) -> bool override {
      ++prefetches_;
      if (metadata_) throw MetadataCommitBusy("test pressure");
      throw ObjectIOBusy();
    }
    void Write(const std::vector<PageBuffer> &) override {}
    void Delete(page_id_t) override {}
    bool metadata_{true};
    int reads_{0}, prefetches_{0};
  };
  auto pages = std::make_shared<BusyPages>();
  BufferPoolManager pool(4, pages, {1024 * 1024, 1024 * 1024, 4, false, 2});
  for (int i = 0; i < 2; ++i) {
    const auto page = pool.NewPage();
    pages->metadata_ = i == 0;
    EXPECT_NO_THROW(pool.PrefetchPages({page}));
    auto guard = pool.ReadPage(page);
    EXPECT_EQ(guard.GetData()[0], 42);
  }
  EXPECT_EQ(pages->prefetches_, 2);
  EXPECT_EQ(pages->reads_, 2);
}

TEST(FinalPerformanceTest, PreserveFlushesPreparedPrefixAndReportsEveryPressureEvent) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  options.metadata_.max_live_pages_ = 32;
  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  auto value = [](unsigned seed) { return std::vector<std::byte>(4300, static_cast<std::byte>(seed)); };
  auto put = [&](unsigned key, unsigned seed) {
    Durable(metadata.Commit(metadata.Read(), {{{42, 0, key}, value(seed)}}));
  };
  auto drain = [&] {
    while (metadata.Writeback(4).outcome_ != MetadataWritebackOutcome::Clean) {}
  };
  for (unsigned k = 0; k < 36; ++k) {
    put(k, k + 1);
    drain();
    if (k % 6 == 5) ASSERT_EQ(metadata.Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
  }
  std::optional<MetadataSnapshot> old(metadata.Read());
  unsigned updated = 0;
  for (; updated < 36; ++updated) {
    try { put(updated, updated + 101); } catch (const MetadataCommitBusy &) { break; }
  }
  ASSERT_GT(updated, 0);
  unsigned pressure_events = 0;
  for (unsigned i = 0; i < 8; ++i) {
    try { put(updated, updated + 101); }
    catch (const MetadataCommitBusy &error) {
      ++pressure_events;
      const auto &pressure = error.ImagePressure();
      const bool power_of_two = (pressure.event_ & (pressure.event_ - 1)) == 0;
      EXPECT_EQ(pressure.ownership_sampled_, power_of_two);
      EXPECT_EQ(pressure.origin_, MetadataImageOrigin::Create);
      EXPECT_NE(pressure.reclaim_stop_, MetadataReclaimStop::None);
      if (pressure.event_ == 3) {
        std::unique_ptr<FILE, CloseP3Artifact> file(std::tmpfile());
        ASSERT_TRUE(file);
        NodeFatalDiagnostic diagnostic;
        diagnostic.Record(fileno(file.get()), 1, 1, 9, 9, 9, "test", &error, "snapshot", "publish", 9, "seal", 7);
        EXPECT_EQ(diagnostic.Flush(fileno(file.get())), 0);
        const auto report = ReadTurnoverArtifact(file.get());
        EXPECT_THAT(report, ::testing::HasSubstr("\"snapshot_phase\":\"publish\",\"snapshot_index\":9"));
        EXPECT_THAT(report, ::testing::HasSubstr("\"checkpoint_phase\":\"seal\",\"checkpoint_index\":7"));
        EXPECT_THAT(report, ::testing::HasSubstr("\"metadata_post_hoc_sampled\":false"));
        EXPECT_THAT(report, ::testing::HasSubstr("\"pending\":null"));
        EXPECT_THAT(report, ::testing::HasSubstr("\"metadata_reclaim\":{\"borrowed_skipped\":"));
      }
      if (power_of_two) {
        EXPECT_GT(pressure.pending_ + pressure.other_nonreloadable_ + pressure.shared_reloadable_ +
                      pressure.sole_reloadable_, 0);
      }
    }
  }
  EXPECT_GT(pressure_events, 2);
  const auto first = metadata.Writeback(32);
  EXPECT_EQ(first.outcome_, MetadataWritebackOutcome::Durable);
  EXPECT_GT(first.page_count_, 0);
  EXPECT_LT(first.page_count_, 32);
  drain();
  EXPECT_EQ(old->Get({42, 0, 0}), value(1));
  old.reset();
  drain();
  for (unsigned k = 0; k < 36; ++k)
    EXPECT_EQ(metadata.Read().Get({42, 0, k}), value(k + (k < updated ? 101 : 1)));
}

TEST(FinalPerformanceTest, PageReadAndTransactionYieldUnderMetadataPressure) {
  DeviceFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  auto storage = OpenStorage(f);
  auto pages = ObjectPageStorage::Create(storage, {16, {f.config.deployment_.space_, 5}});
  pages->EnsurePages(1);
  auto drain = [&] {
    while (storage->Writeback(4).outcome_ != MetadataWritebackOutcome::Clean) {}
  };
  drain();
  for (unsigned k = 0; k < 48; ++k) {
    Durable(storage->Commit(storage->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{1})}}));
    drain();
    if (k % 6 == 5) ASSERT_EQ(storage->Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
  }
  Durable(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{std::byte{0}}}}));
  drain();
  std::optional<MetadataSnapshot> old(storage->Read());
  bool pressure = false;
  for (unsigned k = 0; k < 48; ++k) {
    try {
      Durable(storage->Commit(storage->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{2})}}));
    } catch (const MetadataCommitBusy &) {
      pressure = true;
      break;
    }
  }
  ASSERT_TRUE(pressure);
  // Inline replacement needs one image. Retained versions consume the final
  // spare images so cold control lookup itself is refused, before data IO.
  std::vector<MetadataSnapshot> pins;
  for (unsigned i = 0; i < 32; ++i) {
    pins.push_back(storage->Read());
    try {
      Durable(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
    } catch (const MetadataCommitBusy &) { break; }
  }
  EXPECT_THROW(storage->Objects().Control({pages->Space(), 0}, 1), MetadataCommitBusy);
  // Mid-wait cancellation: start blocking waits under active pressure, verify
  // they are genuinely blocked, then flip cancel while pressure remains held.
  std::atomic<bool> cancelled{false};
  auto blocked_create = std::async(std::launch::async, [&] {
    ObjectPageStorage::Create(storage, {16, {f.config.deployment_.space_, 6}}, &cancelled);
  });
  auto blocked_share = std::async(std::launch::async, [&] {
    storage->ShareObjectRangeBatched([&] { return storage->Objects(); }, {pages->Space(), 1}, {pages->Space(), 1}, 0,
                                     BUSTUB_PAGE_SIZE, 0, &cancelled);
  });
  auto blocked_ensure = std::async(std::launch::async, [&] { pages->EnsurePages(32, &cancelled); });
  auto blocked_seal = std::async(std::launch::async, [&] { pages->Seal(1, &cancelled); });
  ObjectTransaction cancel_tx{{{ObjectOperation::Write, {pages->Space(), 1}, 0, ObjectSizeMode::Fixed,
                                std::vector<std::byte>(BUSTUB_PAGE_SIZE, std::byte{9})}},
                              {}};
  auto cancel_submitted = storage->SubmitObjects(cancel_tx);
  ASSERT_EQ(cancel_submitted.admission_, IOAdmission::Accepted);
  EXPECT_EQ(blocked_create.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  EXPECT_EQ(blocked_share.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  EXPECT_EQ(blocked_ensure.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  EXPECT_EQ(blocked_seal.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  EXPECT_FALSE(cancel_submitted.ticket_->WaitFor(std::chrono::milliseconds(20)));
  cancelled.store(true);
  cancel_submitted.ticket_->Cancel();
  ASSERT_EQ(blocked_create.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(blocked_create.get(), ObjectRetryCancelled);
  ASSERT_EQ(blocked_share.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(blocked_share.get(), ObjectRetryCancelled);
  ASSERT_EQ(blocked_ensure.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(blocked_ensure.get(), ObjectRetryCancelled);
  ASSERT_EQ(blocked_seal.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(blocked_seal.get(), ObjectRetryCancelled);
  ASSERT_TRUE(cancel_submitted.ticket_->WaitFor(std::chrono::seconds(2)));
  EXPECT_EQ(cancel_submitted.ticket_->Result().outcome_, JournalOutcome::NotCommitted);
  EXPECT_THROW(Durable(cancel_submitted.ticket_->Result()), ObjectRetryCancelled);
  EXPECT_FALSE(storage->State().object_error_);
  BufferPoolManager pool(4, pages, {1024 * 1024, 1024 * 1024, 4, false, 2});
  pool.SetNextPageIdForRecovery(1);
  EXPECT_NO_THROW(pool.PrefetchPages({0}));
  auto read = std::async(std::launch::async, [&] {
    auto guard = pool.ReadPage(0);
    return guard.GetData()[0];
  });
  ObjectTransaction tx{{{ObjectOperation::Write, {pages->Space(), 1}, 0, ObjectSizeMode::Fixed,
                          std::vector<std::byte>(BUSTUB_PAGE_SIZE, std::byte{7})}}, {}};
  auto submitted = storage->SubmitObjects(tx);
  ASSERT_EQ(submitted.admission_, IOAdmission::Accepted);
  EXPECT_FALSE(submitted.ticket_->WaitFor(std::chrono::milliseconds(20)));
  EXPECT_EQ(read.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  pins.clear();
  old.reset();
  drain();
  ASSERT_TRUE(submitted.ticket_->WaitFor(std::chrono::seconds(2)));
  Durable(submitted.ticket_->Result());
  EXPECT_EQ(read.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  static_cast<void>(read.get());
  EXPECT_FALSE(storage->State().object_error_);
  pool.Close();
  pages.reset();
  storage->Close();
  EXPECT_THROW(storage->WaitForRetry(), MetadataError);
}

TEST(FinalPerformanceTest, DrainCancelsBlockedCheckpointMidWaitAndSeparatesTracks) {
  DeviceFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  auto storage = OpenStorage(f);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "business", files);
  const ObjectKey registry{f.config.deployment_.space_, 5};
  auto machine = BusTubRaftStateMachine::OpenObjectPages(
      directory.get(), files, 64, {storage, {16, registry}, f.config.deployment_.pages_->cache_});
  ApplySql(*machine, 1, "CREATE TABLE t(id int PRIMARY KEY, v int);");
  ApplySql(*machine, 2, "INSERT INTO t VALUES (1, 10);");
  auto drain = [&] {
    while (storage->Writeback(4).outcome_ != MetadataWritebackOutcome::Clean) {}
  };
  drain();
  for (unsigned k = 0; k < 48; ++k) {
    Durable(storage->Commit(storage->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{1})}}));
    drain();
    if (k % 6 == 5) ASSERT_EQ(storage->Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
  }
  Durable(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{std::byte{0}}}}));
  drain();
  std::optional<MetadataSnapshot> old;
  std::vector<MetadataSnapshot> pins;
  auto saturate = [&] {
    old.emplace(storage->Read());
    for (unsigned k = 0; k < 48; ++k) {
      try {
        Durable(storage->Commit(storage->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{2})}}));
      } catch (const MetadataCommitBusy &) { break; }
    }
    for (unsigned i = 0; i < 32; ++i) {
      pins.push_back(storage->Read());
      try {
        Durable(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
      } catch (const MetadataCommitBusy &) { break; }
    }
  };
  saturate();
  // Phase A: background local checkpoint blocked in FlushDirtyPages exits promptly on Drain.
  ASSERT_TRUE(machine->RequestCheckpoint(2, 3));
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  {
    auto draining = std::async(std::launch::async, [&] {
      machine->SetSnapshotDraining(true);
      machine->DrainCheckpoint();
      machine->SetSnapshotDraining(false);
    });
    ASSERT_EQ(draining.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_NO_THROW(draining.get());
  }
  EXPECT_EQ(machine->CheckpointProgress().phase_, SnapshotPhase::None);
  EXPECT_EQ(machine->PollCheckpoint(), 0);
  // Phase B: capture Raft snapshot before metadata saturates, then saturate
  // metadata while background Clone runs and verify mid-wait Drain cancels it.
  pins.clear();
  old.reset();
  drain();
  auto writer = machine->CaptureSharedSnapshot(*storage, 2, 3);
  ASSERT_TRUE(writer);
  saturate();
  const auto snap_dest = ObjectKey{f.config.deployment_.space_, 99};
  auto export_future = std::async(std::launch::async, [&] { return writer(*storage, snap_dest, 64 * 1024 * 1024); });
  const auto wait_clone = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (machine->RaftSnapshotProgress().phase_ != SnapshotPhase::Clone &&
         std::chrono::steady_clock::now() < wait_clone) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  const auto snap = machine->RaftSnapshotProgress();
  EXPECT_EQ(snap.phase_, SnapshotPhase::Clone);
  EXPECT_EQ(snap.index_, 2);
  EXPECT_EQ(machine->CheckpointProgress().phase_, SnapshotPhase::None);
  EXPECT_EQ(machine->CheckpointProgress().index_, 0);
  EXPECT_EQ(export_future.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  machine->SetSnapshotDraining(true);
  ASSERT_EQ(export_future.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(export_future.get(), ObjectRetryCancelled);
  machine->SetSnapshotDraining(false);
  pins.clear();
  old.reset();
  drain();
  machine.reset();
  storage->Close();
}
namespace {
struct RetirementFixture : DeviceFixture {
  RetirementFixture() {
    // Keep production Direct IO and all Journal barriers, but bound format/open
    // scanning to a small device; these tests write only a few hundred KiB.
    constexpr uint64_t mib = 1024 * 1024;
    config.layout_.regions_ = {*StorageByteRange::Create(2 * mib, 4 * mib),
                               *StorageByteRange::Create(6 * mib, 16 * mib),
                               *StorageByteRange::Create(22 * mib, 8 * mib)};
    config.layout_.capacity_ = 30 * mib;
    config.deployment_.storage_.metadata_.page_limit_ = 1024;
    std::filesystem::resize_file(config.deployment_.storage_.device_path_, config.layout_.capacity_);
  }
};
// Real bounded metadata pressure: retained roots exhaust the image cache before
// Journal admission. Releasing the roots, not a clock deadline, permits commit.
class RetirementPressure {
 public:
  explicit RetirementPressure(std::shared_ptr<NodeStorage> storage) : storage_(std::move(storage)) {
    Flush();
    for (unsigned k = 0; k < 48; ++k) {
      Durable(storage_->Commit(storage_->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{1})}}));
      Flush();
      if (k % 6 == 5) EXPECT_EQ(storage_->Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
    }
    Durable(storage_->Commit(storage_->Read(), {{{42, 0, 999}, std::vector<std::byte>{std::byte{0}}}}));
    Flush();
  }
  void Saturate() {
    old_.emplace(storage_->Read());
    for (unsigned k = 0; k < 48; ++k) {
      try {
        Durable(storage_->Commit(storage_->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, std::byte{2})}}));
      } catch (const MetadataCommitBusy &) { break; }
    }
    for (unsigned i = 0; i < 32; ++i) {
      pins_.push_back(storage_->Read());
      try {
        Durable(storage_->Commit(storage_->Read(), {{{42, 0, 999}, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
      } catch (const MetadataCommitBusy &) { break; }
    }
  }
  auto ReleaseOneOldVersion() -> bool {
    if (pins_.size() < 2) return false;
    // Keep the current root pinned so the next transaction cannot recycle it.
    pins_.erase(pins_.end() - 2);
    return true;
  }
  void Release() {
    pins_.clear();
    old_.reset();
    Flush();
  }
  void Flush() {
    while (storage_->Writeback(4).outcome_ != MetadataWritebackOutcome::Clean) {}
  }
 private:
  std::shared_ptr<NodeStorage> storage_;
  std::optional<MetadataSnapshot> old_;
  std::vector<MetadataSnapshot> pins_;
};
class CapturedKv : public KvStateMachine {
 public:
  auto SupportsSharedSnapshot(const NodeStorage &, uint64_t) const -> bool override { return true; }
  auto CaptureSharedSnapshot(NodeStorage &, uint64_t, uint64_t) -> SharedSnapshotWriter override {
    return [bytes = CreateSnapshot()](NodeStorage &storage, const ObjectKey &key, uint64_t) {
      ObjectTransaction transaction{{{ObjectOperation::Append, key, 0, ObjectSizeMode::Variable, bytes}}, {}};
      transaction.objects_.front().common_only_ = true;
      auto submitted = storage.SubmitObjects(transaction);
      while (submitted.admission_ == IOAdmission::Full) {
        std::this_thread::yield();
        submitted = storage.SubmitObjects(transaction);
      }
      if (submitted.admission_ != IOAdmission::Accepted) throw std::runtime_error("test capture not admitted");
      submitted.ticket_->Wait();
      const auto result = submitted.ticket_->Result();
      if (result.error_) std::rethrow_exception(result.error_);
      if (result.outcome_ != JournalOutcome::Durable) throw std::runtime_error("test capture not durable");
      return SharedSnapshotResult{bytes.size(), Crc32c(bytes)};
    };
  }
};
template <class Predicate>
auto AwaitRetirement(Predicate ready) -> bool {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!ready()) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::yield();
  }
  return true;
}
auto HoldRetirementLane(NodeStorage &storage, uint64_t space) -> ObjectTransactionSubmission {
  ObjectTransaction transaction{{}, {{{space, 9}, 1, std::vector<std::byte>{std::byte{1}}}}};
  auto submitted = storage.SubmitObjects(transaction);
  while (submitted.admission_ == IOAdmission::Full) {
    std::this_thread::yield();
    submitted = storage.SubmitObjects(transaction);
  }
  EXPECT_EQ(submitted.admission_, IOAdmission::Accepted);
  submitted.ticket_->Wait();
  Durable(submitted.ticket_->Result());
  return submitted;  // Retaining this completed ticket occupies the one ordinary lane.
}
auto CollectRemoved(RaftObjectStorage &objects, size_t expected) -> size_t {
  size_t removed = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (removed < expected && std::chrono::steady_clock::now() < deadline) {
    removed += objects.Collect(1);
    std::this_thread::yield();
  }
  return removed;
}
void ExpectRemoved(NodeStorage &storage, uint64_t space, uint64_t object) {
  EXPECT_FALSE(storage.Objects().Control({space, 4}, object));
  EXPECT_THAT([&] { storage.Objects().Describe({space, object}); },
              testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                    ObjectMappingErrorCode::NotFound)));
}
auto RetirementNodeConfig(DeviceFixture &f) -> DistributedNodeConfig {
  DistributedNodeConfig config;
  config.node_id_ = 1;
  config.group_id_ = "retirement-restart";
  config.data_directory_ = f.root / "raft";
  config.raft_listen_ = {"127.0.0.1", 0};
  config.client_listen_ = {"127.0.0.1", 0};
  config.peers_ = {{2, {{"127.0.0.1", 20002}, {"127.0.0.1", 30002}}},
                   {3, {{"127.0.0.1", 20003}, {"127.0.0.1", 30003}}}};
  config.election_timeout_min_ms_ = 600000;
  config.election_timeout_max_ms_ = 900000;
  config.object_storage_ = f.config.deployment_;
  return config;
}
}  // namespace

namespace {
void S1Submit(NodeStorage &storage, ObjectTransaction tx) {
  for (auto &mutation : tx.objects_) {
    if (mutation.operation_ == ObjectOperation::Write) mutation.common_only_ = true;
  }
  auto submitted = storage.SubmitObjects(tx);
  ASSERT_EQ(submitted.admission_, IOAdmission::Accepted);
  submitted.ticket_->Wait();
  Durable(submitted.ticket_->Result());
}
void S1ExpectWorkspaceRemoved(NodeStorage &storage, uint64_t space, ObjectPageOptions options, uint64_t objects) {
  EXPECT_FALSE(storage.Objects().Control(options.registry_, space));
  EXPECT_TRUE(storage.Objects().Controls({space, 0}, 0, 16).empty());
  for (uint64_t number = 0; number <= objects; ++number) {
    EXPECT_THAT([&] { storage.Objects().Describe({space, number}); },
                testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                      ObjectMappingErrorCode::NotFound)));
  }
}
// The writer owns real mapping roots and read leases, with only a weak observer
// in the test. Keep SnapshotCapture alive after failure, just as Raft does until
// FinishSnapshotCapture gets its next protocol turn.
class S1FailingCapture : public KvStateMachine {
 public:
  struct Resources {
    ObjectMappingSnapshot view_;
    ObjectReadLease lease_;
    ObjectPageCapture pages_;
  };
  std::shared_ptr<ObjectPageStorage> pages_;
  std::weak_ptr<Resources> captured_;
  bool cancel_{false};
  auto SupportsSharedSnapshot(const NodeStorage &, uint64_t) const -> bool override { return true; }
  auto CaptureSharedSnapshot(NodeStorage &storage, uint64_t, uint64_t) -> SharedSnapshotWriter override {
    auto view = storage.Objects();
    auto resources = std::make_shared<Resources>(Resources{
        view, storage.ProtectObject(view, {pages_->Space(), 1}, 0, BUSTUB_PAGE_SIZE),
        pages_->Capture(1, std::nullopt)});
    captured_ = resources;
    return [resources, cancel = cancel_](NodeStorage &, const ObjectKey &, uint64_t) -> SharedSnapshotResult {
      if (cancel) throw ObjectRetryCancelled();
      throw std::runtime_error("S1 capture failure");
    };
  }
};
}  // namespace

TEST(FinalPerformanceTest, S1CaptureFailureReleasesViewsAndReadLeasesBeforeFinish) {
  for (const bool cancel : {false, true}) {
    SCOPED_TRACE(cancel);
    RetirementFixture f;
    auto storage = OpenStorage(f);
    auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    auto snapshots = SnapshotStore::OpenObjects(objects);
    S1FailingCapture machine;
    machine.cancel_ = cancel;
    machine.pages_ = ObjectPageStorage::Create(storage, {16, {f.config.deployment_.space_, 5}});
    machine.pages_->EnsurePages(1);
    const ObjectKey key{machine.pages_->Space(), 1};
    S1Submit(*storage, {{{ObjectOperation::Write, key, 0, ObjectSizeMode::Variable,
                         std::vector<std::byte>(BUSTUB_PAGE_SIZE, std::byte{7})}}, {}});
    const auto allocation = storage->Objects().Resolve(key, 0, BUSTUB_PAGE_SIZE).spans_.front().data_->allocation_;
    auto capture = snapshots->PrepareCapture(1, 3, machine);
    ASSERT_TRUE(capture);
    ASSERT_FALSE(machine.captured_.expired());
    Durable(storage->RemoveObject(storage->Objects(), key));
    const auto pinned = storage->ReclaimObject(storage->Objects(), key, allocation);
    EXPECT_GT(pinned.pinned_bytes_, 0U);
    EXPECT_EQ(pinned.released_bytes_, 0U);
    if (cancel) {
      EXPECT_THROW(capture->build_(), ObjectRetryCancelled);
    } else {
      EXPECT_THAT([&] { capture->build_(); },
                  testing::ThrowsMessage<std::runtime_error>(testing::HasSubstr("S1 capture failure")));
    }
    EXPECT_TRUE(machine.captured_.expired());
    const auto released = storage->ReclaimObject(storage->Objects(), key, allocation);
    ASSERT_TRUE(released.commit_);
    Durable(*released.commit_);
    EXPECT_GT(released.released_bytes_, 0U);
    EXPECT_EQ(released.pinned_bytes_, 0U);
    ASSERT_TRUE(capture->build_);  // Neither finish, cancellation nor destruction released the resources.
    capture->cancel_();
    capture.reset();
    machine.pages_.reset();
    snapshots.reset();
    objects.reset();
    storage->Close();
  }
}

TEST(FinalPerformanceTest, S1RetireStepResumesPartialWorkspaceAndProtectsRecoveryRoot) {
  RetirementFixture f;
  auto storage = OpenStorage(f);
  const ObjectPageOptions options{1, {f.config.deployment_.space_, 5}};
  auto pages = ObjectPageStorage::Create(storage, options);
  pages->EnsurePages(3);
  pages->Seal(3);
  const auto space = pages->Space();
  S1Submit(*storage, {{{ObjectOperation::Create, {space, 0}, 0, ObjectSizeMode::Variable, {}}},
                     {{{space, 0}, 2, std::vector<std::byte>{std::byte{1}, std::byte{1}}}}});
  const auto descriptor = storage->Objects().Control({space, 0}, 0);
  ByteWriter root;
  root.PutU64(space);
  S1Submit(*storage, {{}, {{options.registry_, 0, root.Take()}}});
  using Result = ObjectPageStorage::RetireResult;
  EXPECT_EQ(ObjectPageStorage::RetireStep(*storage, space, options), Result::ProtectedRoot);
  EXPECT_EQ(storage->Objects().Control({space, 0}, 0), descriptor);
  EXPECT_NO_THROW(storage->Objects().Describe({space, 0}));
  EXPECT_NO_THROW(storage->Objects().Describe({space, 3}));
  S1Submit(*storage, {{}, {{options.registry_, 0, std::nullopt}}});
  // A crash may leave a sealed descriptor while manifest and a page object are
  // already gone. Open() is neither necessary nor safe for this cleanup path.
  Durable(storage->RemoveObject(storage->Objects(), {space, 0}));
  Durable(storage->RemoveObject(storage->Objects(), {space, 3}));
  Durable(storage->ResizeObject(storage->Objects(), {space, 2}, 0));
  pages.reset();
  std::atomic<bool> cancelled{true};
  EXPECT_EQ(ObjectPageStorage::RetireStep(*storage, space, options, &cancelled), Result::Yielded);
  EXPECT_EQ(storage->Objects().Control({space, 0}, 0), descriptor);
  WorkspaceRetirer retirer(storage, options);
  retirer.Enqueue(space);
  retirer.Enqueue(space);  // Repeated enqueue cannot create duplicate retirement owners.
  EXPECT_EQ(retirer.PendingCount(), 1U);
  ASSERT_TRUE(AwaitRetirement([&] {
    retirer.Collect(1);
    return retirer.Error() || retirer.PendingCount() == 0;
  }));
  EXPECT_FALSE(retirer.Error());
  S1ExpectWorkspaceRemoved(*storage, space, options, 3);
  EXPECT_EQ(ObjectPageStorage::RetireStep(*storage, space, options), Result::Completed);
  EXPECT_EQ(ObjectPageStorage::RetireStep(*storage, space, options), Result::Completed);
  storage->Close();
}

TEST(FinalPerformanceTest, S1WorkingStateRetirementDoesNotBlockStopUnderMetadataPressure) {
  RetirementFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto &machine = DistributedNodeTestPeer::StateMachine(*node);
  const ObjectPageOptions options{f.config.deployment_.pages_->pages_per_object_,
                                  {f.config.deployment_.space_, 5}};
  const auto entries = storage->Objects().Controls(options.registry_, 1, 16);
  ASSERT_EQ(entries.size(), 1U);
  const auto old_space = entries.front().item_;
  ApplySql(machine, 1, "CREATE TABLE t(id int PRIMARY KEY, v int);");
  ApplySql(machine, 2, "INSERT INTO t VALUES (1, 10);");
  std::vector<std::byte> bytes;
  machine.WriteSnapshot([&](const auto &part) { bytes.insert(bytes.end(), part.begin(), part.end()); });
  const SnapshotInput input{0, bytes.size(), [&bytes](uint64_t offset, size_t size) {
                              return std::vector<std::byte>(bytes.begin() + offset, bytes.begin() + offset + size);
                            }};
  auto prepared = machine.PrepareSnapshot(input, 2);
  // Populate an unused tail page of the old workspace so reclamation must free
  // a real allocation, not merely remove a descriptor for an all-hole object.
  const ObjectKey old_page{old_space, 1};
  const auto tail = uint64_t{options.pages_per_object_ - 1} * BUSTUB_PAGE_SIZE;
  S1Submit(*storage, {{{ObjectOperation::Write, old_page, tail, ObjectSizeMode::Variable,
                       std::vector<std::byte>(BUSTUB_PAGE_SIZE, std::byte{7})}}, {}});
  const auto allocation = storage->Objects().Resolve(old_page, tail, BUSTUB_PAGE_SIZE).spans_.front().data_->allocation_;
  std::optional<ObjectReadLease> old_read(storage->ProtectObject(storage->Objects(), old_page, tail, BUSTUB_PAGE_SIZE));
  auto retirer = machine.RetiredWorkspaces();
  ASSERT_TRUE(retirer);
  ASSERT_EQ(retirer->PendingCount(), 0U);
  RetirementPressure pressure(storage);
  node->Start();
  pressure.Saturate();
  EXPECT_THROW(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{std::byte{99}}}}), MetadataCommitBusy);
  auto stopped = std::async(std::launch::async, [&] {
    // Prepare allocated everything before pressure. Install + destruction now
    // exercise the real WorkingState destructor, immediately followed by Stop.
    {
      auto lock = DistributedNodeTestPeer::LockIdle(*node);
      prepared->Install();
      prepared.reset();
    }
    node->Stop();
  });
  const auto status = stopped.wait_for(std::chrono::seconds(2));
  EXPECT_EQ(status, std::future_status::ready);
  if (status == std::future_status::ready) {
    EXPECT_NO_THROW(stopped.get());
    EXPECT_EQ(retirer->PendingCount(), 1U);
    EXPECT_FALSE(retirer->Error());
    EXPECT_THROW(storage->Commit(storage->Read(), {{{42, 0, 999}, std::vector<std::byte>{std::byte{98}}}}), MetadataCommitBusy);
  }
  pressure.Release();  // A regression can unwind instead of hanging the test's future destructor.
  if (stopped.valid()) EXPECT_NO_THROW(stopped.get());
  EXPECT_TRUE(storage->Objects().Control(options.registry_, old_space));
  node->Start();
  EXPECT_FALSE(retirer->Cancellation()->load());
  ASSERT_TRUE(AwaitRetirement([&] {
    machine.CollectRetiredWorkspaces(1);
    return retirer->Error() || retirer->PendingCount() == 0;
  }));
  EXPECT_FALSE(retirer->Error());
  S1ExpectWorkspaceRemoved(*storage, old_space, options, 1);
  EXPECT_EQ(storage->Objects().Controls(options.registry_, 1, 16).size(), 1U);
  EXPECT_EQ(ClientQueryResultCodec::Decode(machine.ExecuteReadSql("SELECT v FROM t;", 2).payload_).rows_,
            (std::vector<std::vector<std::string>>{{"10"}}));
  node->Stop();  // Join maintenance before observing the final physical release.
  EXPECT_GT(storage->ReclaimObject(storage->Objects(), old_page, allocation).pinned_bytes_, 0U);
  old_read.reset();
  const auto before = storage->Usage().data_.committed_bytes_;
  const auto reclaimed = storage->ReclaimObject(storage->Objects(), old_page, allocation);
  ASSERT_TRUE(reclaimed.commit_);
  Durable(*reclaimed.commit_);
  EXPECT_GT(reclaimed.released_bytes_, 0U);
  EXPECT_EQ(reclaimed.pinned_bytes_, 0U);
  EXPECT_EQ(storage->Usage().data_.committed_bytes_, before - reclaimed.released_bytes_);
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  node.reset();
}

TEST(FinalPerformanceTest, S1NestedSnapshotDrainingKeepsCancellationUntilLastOwner) {
  RetirementFixture f;
  auto storage = OpenStorage(f);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "business", files);
  auto machine = BusTubRaftStateMachine::OpenObjectPages(
      directory.get(), files, 64, {storage, {16, {f.config.deployment_.space_, 5}}, f.config.deployment_.pages_->cache_});
  ApplySql(*machine, 1, "CREATE TABLE t(id int PRIMARY KEY);");
  auto first = machine->CaptureSharedSnapshot(*storage, 1, 3);
  auto second = machine->CaptureSharedSnapshot(*storage, 1, 3);
  const ObjectKey destination{f.config.deployment_.space_, 99};
  machine->SetSnapshotDraining(true);
  machine->SetSnapshotDraining(true);
  EXPECT_THROW(first(*storage, destination, 1024 * 1024), ObjectRetryCancelled);
  first = {};
  machine->SetSnapshotDraining(false);
  EXPECT_THROW(second(*storage, destination, 1024 * 1024), ObjectRetryCancelled);
  second = {};
  machine->SetSnapshotDraining(false);
  ASSERT_TRUE(machine->RequestCheckpoint(1, 3));
  EXPECT_NO_THROW(machine->DrainCheckpoint());
  EXPECT_EQ(machine->PollCheckpoint(), 1U);
  machine.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, S1RaftDrainJoinsCheckpointBeforeClearingCancellation) {
  class DrainOrderMachine : public KvStateMachine {
   public:
    std::vector<std::string> events_;
    bool draining_{false}, fail_{false};
    void SetSnapshotDraining(bool draining) override {
      draining_ = draining;
      events_.push_back(draining ? "enter" : "leave");
    }
    void DrainCheckpoint() override {
      EXPECT_TRUE(draining_);
      events_.push_back("checkpoint");
      if (fail_) throw std::runtime_error("S1 checkpoint failure");
    }
  };
  RetirementFixture f;
  auto files = std::make_shared<PosixDurableStorage>();
  auto machine = std::make_shared<DrainOrderMachine>();
  auto transport = std::make_shared<InMemoryRaftTransport>();
  auto stable = StableStore::Open(f.root / "raft", files);
  auto log = LogStore::Open(f.root / "raft/log", files, 0);
  auto snapshots = SnapshotStore::Open(f.root / "raft/snapshots", files);
  SynchronousTestNode node(RaftNodeConfig{1, {1, 2, 3}, 100, 300, 50, "S1-drain"}, transport,
                           std::move(stable), std::move(log), machine, std::move(snapshots));
  for (const bool fail : {false, true}) {
    machine->events_.clear();
    machine->fail_ = fail;
    if (fail) {
      EXPECT_THROW(node.Drain(), std::runtime_error);
    } else {
      EXPECT_NO_THROW(node.Drain());
    }
    EXPECT_EQ(machine->events_, (std::vector<std::string>{"enter", "checkpoint", "leave"}));
    EXPECT_FALSE(machine->draining_);
  }
  machine->fail_ = false;
}

TEST(FinalPerformanceTest, A5ReplaceBodyFailureRetiresOrDefersCandidates) {
  for (const bool draining : {false, true}) {
    SCOPED_TRACE(draining);
    RetirementFixture f;
    const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
    f.config.deployment_.storage_.objects_->max_write_bytes_ = unit;
    f.config.deployment_.raft_.io_chunk_bytes_ = 2 * unit;
    auto storage = OpenStorage(f);
    auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    ObjectLogStore log(objects, 0, std::make_shared<std::mutex>());
    const auto candidate = RaftObjectStorageTestPeer::NextObject(*objects);
    if (draining) objects->EnterDraining();
    EXPECT_THAT([&] { log.Replace(1, {{1, 1, 1, EntryType::COMMAND_BATCH, std::vector<std::byte>(2 * unit)}}); },
                testing::Throws<MetadataError>(testing::Property(&MetadataError::IsTransientSpace, false)));
    EXPECT_EQ(log.Last(), 0U);
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), candidate + 1);
    EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), draining ? 1U : 0U);
    EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
    if (draining) objects->LeaveDraining();
    EXPECT_EQ(CollectRemoved(*objects, 1), 1U);
    ExpectRemoved(*storage, f.config.deployment_.space_, candidate);
    storage->Close();
  }
}

TEST(FinalPerformanceTest, A5PublishMarkerSeparatesCheckFromStoppedCommit) {
  RetirementFixture f;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  ObjectLogStore log(objects, 0, std::make_shared<std::mutex>());
  bool started = false;
  EXPECT_THROW(ObjectLogStoreTestPeer::PublishProbe(log, f.config.deployment_.storage_.transactions_->max_operations_,
                                                   &started), std::invalid_argument);
  EXPECT_FALSE(started);
  storage->Close();
  EXPECT_THROW(ObjectLogStoreTestPeer::PublishProbe(log, 1, &started), MetadataError);
  EXPECT_TRUE(started);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
}

TEST(FinalPerformanceTest, A5ReplaceIndeterminateKeepsPublishedLogAndErrorPrecedesDraining) {
  RetirementFixture f;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  const ReplicatedLogEntry entry{1, 1, 7, EntryType::NOOP, {}};
  const auto candidate = RaftObjectStorageTestPeer::NextObject(*objects);
  {
    ObjectLogStore log(objects, 0, std::make_shared<std::mutex>());
    const auto faults = a5_sync_faults.load();
    // Candidate Journal, body Data, body Journal, then publication Journal.
    a5_sync_countdown.store(4);
    EXPECT_THROW(log.Replace(1, {entry}), std::system_error);
    a5_sync_countdown.store(0);
    EXPECT_EQ(a5_sync_faults.load(), faults + 1);
    EXPECT_EQ(log.Last(), 0U);  // Foreground never reported durable success.
    const auto error = RaftObjectStorageTestPeer::RecordedError(*objects);
    ASSERT_TRUE(error);  // Only an Indeterminate Commit records this error.
    EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
    objects->EnterDraining();
    EXPECT_NO_THROW(RaftObjectStorageTestPeer::Retire(*objects, candidate));
    EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
    EXPECT_EQ(RaftObjectStorageTestPeer::RecordedError(*objects), error);
    objects->LeaveDraining();
  }
  objects.reset();
  storage->Close();
  storage->Open();
  objects = RaftObjectStorage::Open(storage, space, f.config.deployment_.raft_);
  ObjectLogStore recovered(objects, 0, std::make_shared<std::mutex>());
  ASSERT_EQ(recovered.Last(), 1U);
  EXPECT_EQ(recovered.Entries(1, 1).front().term_, entry.term_);
  EXPECT_EQ(objects->Collect(8), 0U);
  EXPECT_GT(storage->Objects().Describe({space, candidate}).size_, 0U);
  const auto owner = storage->Objects().Control({space, 4}, candidate);
  ASSERT_TRUE(owner);
  ByteReader reader(*owner);
  EXPECT_EQ(reader.ReadU64(), 1U);
  EXPECT_EQ(reader.ReadU64(), 1U);  // Live, never retired by Replace's catch.
  storage->Close();
}

TEST(FinalPerformanceTest, A5DeferredFixedLimitFailsPendingAdmissionAndCloses) {
  RetirementFixture f;
  auto options = f.config.deployment_.storage_;
  options.objects_->allocator_.max_reservations_ = 1;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  options.journal_.max_record_bytes_ = 32 * unit;
  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  DataAllocator allocator(metadata, options.objects_->allocator_);
  Durable(allocator.Create());
  ObjectMappingStore mapping(allocator, options.objects_->mapping_);
  Durable(mapping.Create());
  ObjectReferenceManager refs(mapping, options.objects_->references_);
  RegionManager regions(bootstrap);
  auto limits = options.io_;
  limits.max_buffer_bytes_ = 8 * unit;
  limits.progress_buffer_bytes_ = 0;
  ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
              options.objects_->max_write_bytes_, limits, 0);
  const auto space = mapping.CreateSpace(mapping.Read());
  Durable(space.result_);
  const ObjectKey key{*space.space_, 17}, waiting_key{*space.space_, 18};
  Durable(mapping.CreateObject(mapping.Read(), key, 0, ObjectSizeMode::Variable));
  Durable(mapping.CreateObject(mapping.Read(), waiting_key, 0, ObjectSizeMode::Variable));
  // Persist a recoverable Deferred obligation before starting its executor.
  // Its Data batch exceeds the fixed IO buffer limit, but Journal redo fits.
  {
    const auto view = mapping.Read();
    std::vector<ObjectChange> changes{{ObjectOperation::Write, key, view.Describe(key).version_, 0,
                                       16 * unit, ObjectSizeMode::Variable, {}, true}};
    std::vector<CommonInput> bytes(1);
    bytes.front().owned_.resize(16 * unit, std::byte{42});
    auto write = io.WriteCommon(view, &changes, bytes, {}, {});
    ASSERT_TRUE(write.durable_);
    Durable(ObjectMappingAccess::Apply(mapping, view, changes, &*write.reservation_, {}, {bytes.front().owned_}));
  }
  auto reservation = allocator.Reserve(unit);  // Force the next task into Pending admission retry.
  auto memory = std::make_shared<ResourceBudget>(ResourceBudgetOptions{256 * unit, unit, 128 * unit});
  auto pressure = ResourceAccount::Create(memory);
  ASSERT_TRUE(pressure->Reserve(248 * unit, true));
  ResourceCharge held(pressure, 248 * unit, true);  // Deferred cannot yet reserve its 16-unit payload.
  ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, memory);
  ObjectMutation op{ObjectOperation::Write, waiting_key, 0, ObjectSizeMode::Variable,
                    std::vector<std::byte>(unit, std::byte{7})};
  op.common_only_ = true;
  ObjectTransaction tx{{std::move(op)}, {}};
  auto submitted = pipeline.Submit(tx);
  ASSERT_EQ(submitted.admission_, IOAdmission::Accepted);
  EXPECT_TRUE(AwaitRetirement([&] { return submitted.ticket_->WaitingForMetadataAdmission(); }));
  EXPECT_FALSE(submitted.ticket_->WaitFor(std::chrono::milliseconds(0)));
  EXPECT_FALSE(pipeline.Error());
  // Hold a separate accepted Journal at its actual completion boundary.
  A5SyncGate gate;
  ObjectTransaction committing{{}, {{{*space.space_, 19}, 1, std::vector<std::byte>{std::byte{9}}}}};
  auto accepted = pipeline.Submit(committing);
  ASSERT_EQ(accepted.admission_, IOAdmission::Accepted);
  ASSERT_TRUE(gate.Entered());
  held.Reset();
  const bool finished = submitted.ticket_->WaitFor(std::chrono::seconds(2));
  EXPECT_TRUE(finished);  // Must finish with accepting_ still true and allocator still occupied.
  EXPECT_TRUE(AwaitRetirement([&] { return pipeline.Error() != nullptr; }));
  const auto error = pipeline.Error();
  ASSERT_TRUE(error);
  EXPECT_THAT([&] { std::rethrow_exception(error); },
              testing::Throws<MetadataError>(testing::AllOf(
                  testing::Property(&MetadataError::Code, MetadataErrorCode::ResourceUnavailable),
                  testing::Property(&MetadataError::IsTransientSpace, false))));
  if (finished) {
    EXPECT_EQ(submitted.ticket_->Disposition(), ObjectTransactionDisposition::Failed);
    EXPECT_EQ(submitted.ticket_->Result().outcome_, JournalOutcome::NotCommitted);
    EXPECT_EQ(submitted.ticket_->Result().error_, error);
  }
  // The fault must also beat ordinary memory pressure during new submission.
  EXPECT_FALSE(accepted.ticket_->WaitFor(std::chrono::milliseconds(20)));
  ASSERT_TRUE(pressure->Reserve(256 * unit - 1, true));
  ResourceCharge full(pressure, 256 * unit - 1, true);
  ObjectTransaction rejected{{}, {{waiting_key, 1, std::vector<std::byte>(2, std::byte{1})}}};
  EXPECT_EQ(pipeline.Submit(rejected).admission_, IOAdmission::Stopped);
  EXPECT_EQ(rejected.controls_.size(), 1U);
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_EQ(pipeline.Error(), error);
  EXPECT_EQ(ObjectMappingAccess::Pending(mapping.Read(), 1).size(), 1U);  // Recovery obligation survives.
  auto closed = std::async(std::launch::async, [&] { pipeline.Close(); });
  EXPECT_EQ(closed.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
  gate.Release();
  EXPECT_EQ(closed.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  closed.get();
  ASSERT_TRUE(accepted.ticket_->WaitFor(std::chrono::milliseconds(0)));
  Durable(accepted.ticket_->Result());
  EXPECT_EQ(accepted.ticket_->Disposition(), ObjectTransactionDisposition::Durable);
}

TEST(FinalPerformanceTest, R1AllocatorLayoutRejectionAndFreeEpoch) {
  RetirementFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  f.config.layout_.regions_[2] = *StorageByteRange::Create(f.config.layout_.regions_[2].Offset(), 16 * unit);
  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  auto limits = options.objects_->allocator_;
  limits.max_extents_ = 1;
  limits.max_request_bytes_ = 4 * unit + 1;
  DataAllocator allocator(metadata, limits);
  Durable(allocator.Create());
  auto reject = [](auto action, AllocationErrorCode code, bool layout) {
    try {
      action();
      FAIL() << "expected allocation rejection";
    } catch (const AllocationError &error) {
      EXPECT_EQ(error.Code(), code);
      EXPECT_EQ(error.IsLayoutRejected(), layout);
    }
  };
  EXPECT_EQ(allocator.FreeEpoch(), 0);
  std::optional<DataAllocationLease> lease;
  {
    auto pending = allocator.Reserve(unit);
    lease.emplace(pending.Lease());
    reject([&] { allocator.SetQuarantine(metadata.Read(), pending.Extents(), true); },
           AllocationErrorCode::ResourceUnavailable, false);
  }
  EXPECT_EQ(allocator.FreeEpoch(), 0);  // The last IO lease still owns the reservation.
  lease.reset();
  EXPECT_GT(allocator.FreeEpoch(), 0);
  auto epoch = allocator.FreeEpoch();
  std::vector<StorageByteRange> committed;
  {
    auto reservation = allocator.Reserve(unit);
    committed = reservation.Extents();
    Durable(allocator.Commit(metadata.Read(), reservation, {}));
    EXPECT_EQ(allocator.FreeEpoch(), epoch);
  }
  EXPECT_EQ(allocator.FreeEpoch(), epoch);  // Committed reservation destruction is not a release.
  Durable(allocator.Release(metadata.Read(), committed, {}));
  EXPECT_GT(allocator.FreeEpoch(), epoch);
  {
    auto reservation = allocator.Reserve(unit);
    Durable(allocator.Commit(metadata.Read(), reservation, {}));
    committed = reservation.Extents();
  }
  Durable(allocator.SetQuarantine(metadata.Read(), committed, true));
  epoch = allocator.FreeEpoch();
  Durable(allocator.Release(metadata.Read(), committed, {}));
  EXPECT_EQ(allocator.FreeEpoch(), epoch);  // Quarantine still masks the released committed bit.
  Durable(allocator.SetQuarantine(metadata.Read(), committed, false));
  EXPECT_GT(allocator.FreeEpoch(), epoch);
  epoch = allocator.FreeEpoch();
  // A failed quarantine transaction must roll back its temporary ReservationFence.
  const auto stale = metadata.Read();
  Durable(metadata.Commit(metadata.Read(), {{{42, 1, 1}, std::vector<std::byte>{std::byte{1}}}}));
  EXPECT_THROW(allocator.SetQuarantine(stale, committed, true), MetadataError);
  EXPECT_GT(allocator.FreeEpoch(), epoch);
  EXPECT_EQ(allocator.Usage().free_bytes_, 16 * unit);
  reject([&] { allocator.Reserve(4 * unit + 1); }, AllocationErrorCode::ResourceUnavailable, false);
  auto tiny_bitmap = limits;
  tiny_bitmap.max_bitmap_bytes_ = 1;
  reject([&] { DataAllocator over_budget(metadata, tiny_bitmap); }, AllocationErrorCode::ResourceUnavailable, false);
  reject([&] { allocator.SetQuarantine(metadata.Read(), {*StorageByteRange::Create(0, 5 * unit)}, true); },
         AllocationErrorCode::ResourceUnavailable, false);
  // Eight genuine one-unit holes: plenty of bytes, but max_extents==1 cannot place two units.
  for (uint64_t i = 1; i < 16; i += 2)
    Durable(allocator.SetQuarantine(metadata.Read(), {*StorageByteRange::Create(i * unit, unit)}, true));
  epoch = allocator.FreeEpoch();
  reject([&] { allocator.Reserve(2 * unit); }, AllocationErrorCode::ResourceUnavailable, true);
  EXPECT_EQ(allocator.FreeEpoch(), epoch);  // Rejected search did not reserve/free anything.
  for (uint64_t i = 0; i < 16; i += 2)
    Durable(allocator.SetQuarantine(metadata.Read(), {*StorageByteRange::Create(i * unit, unit)}, true));
  reject([&] { allocator.Reserve(unit); }, AllocationErrorCode::NoSpace, false);
}

TEST(FinalPerformanceTest, R1AllocatorSearchLimitIsLayoutRejection) {
  RetirementFixture f;
  auto options = f.config.deployment_.storage_;
  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  auto limits = options.objects_->allocator_;
  limits.max_search_nodes_ = 1;
  DataAllocator allocator(metadata, limits);
  Durable(allocator.Create());
  Durable(allocator.SetQuarantine(metadata.Read(), {*StorageByteRange::Create(0, limits.allocation_bytes_)}, true));
  try {
    allocator.Reserve(limits.allocation_bytes_);
    FAIL() << "search must descend past the mixed root";
  } catch (const AllocationError &error) {
    EXPECT_EQ(error.Code(), AllocationErrorCode::ResourceUnavailable);
    EXPECT_TRUE(error.IsLayoutRejected());
  }
  EXPECT_EQ(allocator.FreeEpoch(), 0);
}

TEST(FinalPerformanceTest, R1RelocationLayoutBackoffReclaimsAndResumes) {
  for (const bool partial : {false, true}) {
    SCOPED_TRACE(partial);
    RetirementFixture f;
    const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
    f.config.deployment_.storage_.objects_->allocator_.max_extents_ = 1;
    f.config.deployment_.storage_.transactions_->deferred_max_bytes_ = 0;
    f.config.deployment_.raft_.io_chunk_bytes_ = 4 * unit;
    f.config.layout_.regions_[2] = *StorageByteRange::Create(f.config.layout_.regions_[2].Offset(), 32 * unit);
    const auto space = f.config.deployment_.space_;
    {
      auto storage = OpenStorage(f);
      RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
      storage->Close();
    }
    auto node = DistributedNode::Open(RetirementNodeConfig(f));
    auto storage = DistributedNodeTestPeer::Storage(*node);
    auto objects = DistributedNodeTestPeer::Objects(*node);
    auto log = RaftObjectStorageTestPeer::Log(*objects);
    ASSERT_TRUE(log);
    const auto initial_committed = storage->Usage().data_.committed_bytes_;
    std::vector<ReplicatedLogEntry> entries;
    // Seven separate 1-unit segments via suffix replacement consume seven units;
    // with >2048-byte entries, rewriting all seven (4 units) uniquely maximizes gain/cost.
    for (uint64_t i = 1; i <= 7; ++i) {
      entries.push_back({1, i, 1, EntryType::KV_COMMAND, std::vector<std::byte>(2100, std::byte{7})});
      if (i < 7) {
        ReplicatedLogEntry overwritten{1, i + 1, 1, EntryType::NOOP, {}};
        log->Replace(i, {entries.back(), overwritten});
      } else {
        log->Replace(i, {entries.back()});
      }
    }
    EXPECT_EQ(storage->Usage().data_.committed_bytes_, initial_committed + 7 * unit);
    // Unmap the 6 tiny dead suffixes from suffix replacement directly so
    // PlanCleaning() selects all 7 segments on the first Maintain() call.
    for (uint64_t obj = 16; obj < 22; ++obj) {
      const ObjectKey key{space, obj};
      const auto sz = storage->Objects().Describe(key).size_;
      ASSERT_GT(sz, 2100);
      ObjectMutation unmap{ObjectOperation::Unmap, key, sz - 49, ObjectSizeMode::Variable, {}};
      unmap.length_ = 49;
      unmap.common_only_ = true;
      ObjectTransaction tx{{std::move(unmap)}, {}};
      auto sub = storage->SubmitObjects(tx);
      while (sub.admission_ == IOAdmission::Full) {
        std::this_thread::yield();
        sub = storage->SubmitObjects(tx);
      }
      ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
      sub.ticket_->Wait();
      Durable(sub.ticket_->Result());
    }
    ASSERT_FALSE(ObjectLogStoreTestPeer::Active(*log));
    struct Filler { ObjectKey key_; uint64_t allocation_; bool removed_{false}; };
    std::vector<Filler> fillers;
    auto reclaim = [&](ObjectKey key, uint64_t allocation) {
      const auto result = storage->ReclaimObject(storage->Objects(), key, allocation);
      if (result.commit_) Durable(*result.commit_);
      EXPECT_FALSE(result.scanning_);
      return result.released_bytes_;
    };
    auto remove = [&](size_t i) {
      auto &filler = fillers[i];
      ASSERT_FALSE(filler.removed_);
      Durable(storage->RemoveObject(storage->Objects(), filler.key_));
      EXPECT_EQ(reclaim(filler.key_, filler.allocation_), unit);
      filler.removed_ = true;
    };
    const auto filler_count = storage->Usage().data_.free_bytes_ / unit;
    ASSERT_GE(filler_count, 10);
    for (uint64_t i = 0; i < filler_count; ++i) {
      const ObjectKey key{space, 1000 + i};
      Durable(storage->CreateObject(storage->Objects(), key, 0, ObjectSizeMode::Variable));
      ObjectMutation write{ObjectOperation::Append, key, 0, ObjectSizeMode::Variable,
                           std::vector<std::byte>(unit, std::byte{9})};
      write.common_only_ = true;
      ObjectTransaction transaction{{std::move(write)}, {}};
      auto submission = storage->SubmitObjects(transaction);
      ASSERT_EQ(submission.admission_, IOAdmission::Accepted);
      submission.ticket_->Wait();
      Durable(submission.ticket_->Result());
      fillers.push_back({key, storage->Objects().Resolve(key, 0, unit).spans_.front().data_->allocation_});
    }
    ASSERT_EQ(storage->Usage().data_.free_bytes_, 0);
    // Alternating holes never contain a four-unit run. For partial mode leave
    // precisely one two-unit run, consumed by the first durable append chunk.
    for (size_t i = 0; i < fillers.size(); i += 2) remove(i);
    if (partial) {
      // Use the tail run, keeping the earlier holes separated.
      remove(fillers.size() - 1 - fillers.size() % 2);
    }
    const auto initial_free = storage->Usage().data_.free_bytes_;
    const auto owned = RaftObjectStorageTestPeer::Owned(*objects);
    ASSERT_TRUE(log->Maintain());  // Plan.
    ASSERT_TRUE(log->Maintain());  // Read.
    ASSERT_TRUE(log->Maintain());  // Create.
    const auto candidate = RaftObjectStorageTestPeer::NextObject(*objects) - 1;
    // The current planner normally fits a job in one chunk. Narrow only the
    // writer after planning to exercise TryAppend's real durable-prefix path;
    // neither allocation failures nor job.written_ are injected.
    if (partial) RaftObjectStorageTestPeer::Chunk(*objects, 2 * unit);
    // Prove this exact physical layout reports ResourceUnavailable + layout,
    // and that the global transaction classifier still reports Failed.
    const auto probe = RaftObjectStorageTestPeer::TryCommitDetailed(
        *objects, {{{ObjectOperation::Append, {space, candidate}, 0, ObjectSizeMode::Variable,
                     std::vector<std::byte>(4 * unit, std::byte{1})}}, {}});
    ASSERT_EQ(probe.result_, RaftObjectStorageTestPeer::TryCommitResult::Failed);
    ASSERT_TRUE(probe.error_);
    try {
      std::rethrow_exception(probe.error_);
    } catch (const AllocationError &error) {
      EXPECT_EQ(error.Code(), AllocationErrorCode::ResourceUnavailable);
      EXPECT_TRUE(error.IsLayoutRejected());
    }
    // Drive the failure through the production StoreRound error boundary.
    std::promise<void> ran;
    storage->SetStoreMaintenance([&] {
      log->Maintain();
      ran.set_value();
    });
    ASSERT_EQ(ran.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    storage->SetStoreMaintenance({});
    ASSERT_TRUE(ObjectLogStoreTestPeer::Blocked(*log));
    EXPECT_EQ(ObjectLogStoreTestPeer::Partial(*log), partial);
    EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(50));
    ObjectLogStoreTestPeer::HoldRetry(*log);
    EXPECT_EQ(storage->Objects().Describe({space, candidate}).size_, partial ? 2 * unit : 0);
    std::optional<uint64_t> candidate_allocation;
    if (partial)
      candidate_allocation = storage->Objects().Resolve({space, candidate}, 0, 2 * unit).spans_.front().data_->allocation_;
    const auto blocked_epoch = storage->DataFreeEpoch();
    ASSERT_TRUE(log->Maintain());  // Retire is allowed even with the deadline held indefinitely.
    EXPECT_EQ(CollectRemoved(*objects, 1), 1);
    ExpectRemoved(*storage, space, candidate);
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), owned);
    if (candidate_allocation) {
      EXPECT_EQ(reclaim({space, candidate}, *candidate_allocation), 2 * unit);
      EXPECT_GT(storage->DataFreeEpoch(), blocked_epoch);
    }
    EXPECT_EQ(storage->Usage().data_.free_bytes_, initial_free);
    const auto next = RaftObjectStorageTestPeer::NextObject(*objects);
    for (int turn = 0; turn < 100; ++turn) objects->Collect(1);
    EXPECT_FALSE(ObjectLogStoreTestPeer::Active(*log));
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
    if (!partial) {
      // Time alone permits a bounded retry even without a release event.
      for (const auto delay : {100, 200, 400, 800, 1600, 3200, 5000, 5000}) {
        ObjectLogStoreTestPeer::ExpireRetry(*log);
        ASSERT_TRUE(log->Maintain());
        ASSERT_TRUE(log->Maintain());
        ASSERT_TRUE(log->Maintain());
        const auto retry = RaftObjectStorageTestPeer::NextObject(*objects) - 1;
        ASSERT_TRUE(log->Maintain());
        EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(delay));
        ObjectLogStoreTestPeer::HoldRetry(*log);
        ASSERT_TRUE(log->Maintain());
        EXPECT_EQ(CollectRemoved(*objects, 1), 1);
        ExpectRemoved(*storage, space, retry);
      }
      // Start's final LeaveDraining resets the backoff before the next plan.
      objects->EnterDraining();
      objects->LeaveDraining();
      ASSERT_TRUE(log->Maintain());
      EXPECT_FALSE(ObjectLogStoreTestPeer::Blocked(*log));
      EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(0));
      ASSERT_TRUE(log->Maintain());
      ASSERT_TRUE(log->Maintain());
      ASSERT_TRUE(log->Maintain());
      EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(50));
      ObjectLogStoreTestPeer::HoldRetry(*log);
      ASSERT_TRUE(log->Maintain());
      EXPECT_EQ(CollectRemoved(*objects, 1), 1);
    }
    EXPECT_EQ(log->Entries(1, 7), entries);
    EXPECT_FALSE(storage->State().error_);
    EXPECT_FALSE(storage->State().object_error_);
    EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
    EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
    EXPECT_EQ(storage->State().phase_, NodeStoragePhase::Serving);
    EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1, true}).status_, ClientResponseStatus::OK);
    // Foreground append still fits a single hole while relocation is blocked.
    const auto before_foreground = RaftObjectStorageTestPeer::NextObject(*objects);
    entries.push_back({1, 8, 1, EntryType::NOOP, {}});
    log->Replace(8, {entries.back()});
    EXPECT_EQ(log->Entries(1, 8), entries);
    EXPECT_FALSE(log->Maintain());
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), before_foreground);
    // Free external blockers to join holes into a run larger than the rewrite.
    remove(3);
    remove(5);
    remove(7);
    EXPECT_GT(storage->Usage().data_.free_bytes_, initial_free);
    RaftObjectStorageTestPeer::Chunk(*objects, 4 * unit);
    ASSERT_TRUE(log->Maintain());  // Immediate retry despite the held deadline.
    ASSERT_TRUE(ObjectLogStoreTestPeer::Active(*log));
    for (int turn = 0; turn < 10 && ObjectLogStoreTestPeer::Active(*log); ++turn) log->Maintain();
    EXPECT_FALSE(ObjectLogStoreTestPeer::Active(*log));
    EXPECT_FALSE(ObjectLogStoreTestPeer::Blocked(*log));
    EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(0));
    EXPECT_EQ(log->Entries(1, 8), entries);
    EXPECT_EQ(CollectRemoved(*objects, owned), owned);
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), 1);
    EXPECT_FALSE(storage->State().error_);
    EXPECT_FALSE(storage->State().object_error_);
    node->Stop();
  }
}

TEST(FinalPerformanceTest, R1LayoutRejectedMaintenanceKeepsClientWritesAvailable) {
  auto port = []() -> uint16_t {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0) {
      close(fd);
      throw std::runtime_error("bind");
    }
    socklen_t size = sizeof(address);
    if (getsockname(fd, reinterpret_cast<sockaddr *>(&address), &size) != 0) {
      close(fd);
      throw std::runtime_error("getsockname");
    }
    close(fd);
    return ntohs(address.sin_port);
  };
  RetirementFixture f;
  const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
  const auto space = f.config.deployment_.space_;
  f.config.deployment_.storage_.objects_->allocator_.max_extents_ = 1;
  f.config.deployment_.storage_.transactions_->deferred_max_bytes_ = 0;
  f.config.layout_.regions_[2] = *StorageByteRange::Create(f.config.layout_.regions_[2].Offset(), 128 * unit);
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    storage->Close();
  }
  const std::array<uint16_t, 3> raft_ports{port(), port(), port()};
  const std::array<uint16_t, 3> client_ports{port(), port(), port()};
  auto config = [&](NodeId id) {
    auto cfg = RetirementNodeConfig(f);
    cfg.node_id_ = id;
    cfg.group_id_ = "r1-layout";
    cfg.data_directory_ = f.root / ("member-" + std::to_string(id));
    cfg.raft_listen_ = {"127.0.0.1", raft_ports[id - 1]};
    cfg.client_listen_ = {"127.0.0.1", client_ports[id - 1]};
    cfg.peers_.clear();
    for (NodeId peer = 1; peer <= 3; ++peer)
      if (peer != id) cfg.peers_[peer] = {{"127.0.0.1", raft_ports[peer - 1]}, {"127.0.0.1", client_ports[peer - 1]}};
    cfg.tick_interval_ms_ = 5;
    cfg.heartbeat_interval_ms_ = 25;
    cfg.election_timeout_min_ms_ = id == 1 ? 80 : 600;
    cfg.election_timeout_max_ms_ = id == 1 ? 140 : 900;
    if (id != 1) cfg.object_storage_.reset();
    return cfg;
  };
  auto node = DistributedNode::Open(config(1));
  auto peer2 = DistributedNode::Open(config(2));
  auto peer3 = DistributedNode::Open(config(3));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  auto log = RaftObjectStorageTestPeer::Log(*objects);
  peer2->Start();
  peer3->Start();
  node->Start();
  ASSERT_TRUE(AwaitRetirement([&] { return node->HandleRequest(ClientStatusRequestV1{1}).leader_ready_; }));
  storage->SetStoreMaintenance({});
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{92, 1, "CREATE TABLE r1(id int PRIMARY KEY, v varchar(2048));"})
                .status_, ClientResponseStatus::COMMITTED);
  // ObjectSnapshotStore retains 2 snapshots (previous + latest). Three snapshots
  // advance OldestRetained() to K2 inside the live segment, leaving a sub-unit
  // dead prefix (~2.6 KiB in unit 0) while K2+1..K3 span 5 mapped units and
  // rewrite cleanly into 4 units.
  const auto k1 = log->Last();
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::RequestSnapshot(*node); }));
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::SnapshotFinished(*node, k1); }));
  for (uint64_t i = 0; i < 2; ++i) {
    const auto sql = "INSERT INTO r1 VALUES (" + std::to_string(i) + ", '" + std::string(1100, 'p') + "');";
    ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{92, i + 2, sql}).status_, ClientResponseStatus::COMMITTED);
  }
  const auto k2 = log->Last();
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::RequestSnapshot(*node); }));
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::SnapshotFinished(*node, k2); }));
  for (uint64_t i = 2; i < 13; ++i) {
    const auto sql = "INSERT INTO r1 VALUES (" + std::to_string(i) + ", '" + std::string(1100, 'x') + "');";
    ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{92, i + 2, sql}).status_, ClientResponseStatus::COMMITTED);
  }
  const auto k3 = log->Last();
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::RequestSnapshot(*node); }));
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::SnapshotFinished(*node, k3); }));
  // Reclaim any superseded COW units before packing fillers so background GC
  // cannot later coalesce a hole beyond 2 units.
  for (int pass = 0; pass < 4; ++pass) {
    std::promise<void> gc_done;
    storage->SetStoreMaintenance([&] { gc_done.set_value(); });
    ASSERT_EQ(gc_done.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
    storage->SetStoreMaintenance({});
  }
  const auto old_entries = ObjectLogStoreTestPeer::ReadAll(*log);
  uint64_t encoded = 0;
  for (const auto &entry : old_entries) encoded += 9 + LogCodec::Encode(entry).size();
  ASSERT_GT(encoded, 2 * unit);
  ASSERT_LE(encoded, f.config.deployment_.raft_.io_chunk_bytes_);
  std::vector<std::pair<ObjectKey, uint64_t>> fillers;
  const auto count = storage->Usage().data_.free_bytes_ / unit;
  ASSERT_GE(count, 30);
  for (uint64_t i = 0; i < count; ++i) {
    ObjectKey key{space, 10000 + i};
    Durable(storage->CreateObject(storage->Objects(), key, 0, ObjectSizeMode::Variable));
    ObjectMutation write{ObjectOperation::Append, key, 0, ObjectSizeMode::Variable,
                         std::vector<std::byte>(unit, std::byte{8})};
    write.common_only_ = true;
    ObjectTransaction transaction{{std::move(write)}, {}};
    auto submission = storage->SubmitObjects(transaction);
    ASSERT_EQ(submission.admission_, IOAdmission::Accepted);
    submission.ticket_->Wait();
    Durable(submission.ticket_->Result());
    fillers.emplace_back(key, storage->Objects().Resolve(key, 0, unit).spans_.front().data_->allocation_);
  }
  auto release = [&](size_t i) {
    const auto &[key, allocation] = fillers[i];
    Durable(storage->RemoveObject(storage->Objects(), key));
    const auto reclaimed = storage->ReclaimObject(storage->Objects(), key, allocation);
    ASSERT_TRUE(reclaimed.commit_);
    Durable(*reclaimed.commit_);
    EXPECT_EQ(reclaimed.released_bytes_, unit);
  };
  // Real two-unit holes allow small foreground requests but cannot fit relocation.
  for (size_t i = 0; i < fillers.size(); ++i) if (i % 3 != 2) release(i);
  std::promise<void> maintained;
  storage->SetStoreMaintenance([&] {
    for (int round = 0; round < 16 && !ObjectLogStoreTestPeer::Blocked(*log); ++round) objects->Collect(4);
    maintained.set_value();
  });
  ASSERT_EQ(maintained.get_future().wait_for(std::chrono::seconds(3)), std::future_status::ready);
  storage->SetStoreMaintenance({});
  ASSERT_TRUE(ObjectLogStoreTestPeer::Blocked(*log));
  ObjectLogStoreTestPeer::HoldRetry(*log);
  // Drain the retired failed candidate and any superseded snapshot body before
  // verifying steady-state backoff prevents further candidate churn.
  for (int round = 0; round < 16; ++round) objects->Collect(4);
  ASSERT_TRUE(ObjectLogStoreTestPeer::Blocked(*log));
  ObjectLogStoreTestPeer::HoldRetry(*log);
  const auto next = RaftObjectStorageTestPeer::NextObject(*objects);
  for (int turn = 0; turn < 100; ++turn) objects->Collect(1);
  EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
  EXPECT_EQ(ObjectLogStoreTestPeer::ReadAll(*log), old_entries);
  ASSERT_EQ(node->HandleRequest(ClientStatusRequestV1{1, true}).status_, ClientResponseStatus::OK);
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  // Exercise the actual client -> leader -> quorum commit -> business apply path.
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{92, 15, "UPDATE r1 SET v = 'after' WHERE id = 0;"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto after_write = ObjectLogStoreTestPeer::ReadAll(*log);
  ASSERT_GT(after_write.size(), old_entries.size());
  EXPECT_TRUE(std::equal(old_entries.begin(), old_entries.end(), after_write.begin()));
  for (size_t i = 2; i < 27; i += 3) release(i);
  ASSERT_TRUE(AwaitRetirement([&] {
    objects->Collect(1);
    return !ObjectLogStoreTestPeer::Blocked(*log);
  }));
  EXPECT_EQ(ObjectLogStoreTestPeer::ReadAll(*log), after_write);
  EXPECT_EQ(ObjectLogStoreTestPeer::Backoff(*log), std::chrono::milliseconds(0));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1, true}).status_, ClientResponseStatus::OK);
  node->Stop();
  peer2->Stop();
  peer3->Stop();
}

TEST(FinalPerformanceTest, R2OwnershipQuotaAndPristineTailWithoutUnderflow) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 2;
  f.config.deployment_.raft_.segment_bytes_ = 4096;
  f.config.deployment_.raft_.io_chunk_bytes_ = 4096;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
  ObjectLogStore log(objects, 0, std::make_shared<std::mutex>());
  log.Replace(1, {{1, 1, 1, EntryType::NOOP, {}}});
  RaftObjectStorageTestPeer::Candidate(*objects);
  for (const size_t limit : {2, 1}) {
    SCOPED_TRACE(limit);  // Equal and already over budget: subtraction must never wrap.
    RaftObjectStorageTestPeer::QuotaLimit(*objects, limit);
    EXPECT_FALSE(objects->HasCandidateBudget());
    EXPECT_THROW(RaftObjectStorageTestPeer::Candidate(*objects), ObjectOwnershipQuotaBusy);
    const auto next = RaftObjectStorageTestPeer::NextObject(*objects);
    const auto index = log.Last() + 1;
    EXPECT_NO_THROW(log.Replace(index, {{1, index, 1, EntryType::NOOP, {}}}));
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
    const auto before = ObjectLogStoreTestPeer::ReadAll(log);
    EXPECT_THROW(log.Replace(index + 1, {{1, index + 1, 1, EntryType::KV_COMMAND,
                                          std::vector<std::byte>(4096, std::byte{1})}}), ObjectOwnershipQuotaBusy);
    EXPECT_EQ(ObjectLogStoreTestPeer::ReadAll(log), before);
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
  }
  storage->Close();
}

TEST(FinalPerformanceTest, R2DeferredQuotaReclaimsAndReservesBudgetFromRelocation) {
  RetirementFixture f;
  const auto space = f.config.deployment_.space_;
  const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
  f.config.deployment_.raft_.max_owned_objects_ = 4;
  f.config.deployment_.raft_.io_chunk_bytes_ = unit;
  auto storage = OpenStorage(f);
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  auto log_store = LogStore::OpenObjects(objects, 0, 0, 0);
  auto log = RaftObjectStorageTestPeer::Log(*objects);
  ASSERT_TRUE(log);
  for (uint64_t i = 1; i <= 3; ++i) {
    std::vector<ReplicatedLogEntry> entries{{1, i, 1, EntryType::KV_COMMAND, std::vector<std::byte>(100, std::byte{3})}};
    if (i < 3) entries.push_back({1, i + 1, 1, EntryType::NOOP, {}});
    log->Replace(i, entries);
  }
  const auto dead = RaftObjectStorageTestPeer::Candidate(*objects);
  RaftObjectStorageTestPeer::AppendBody(*objects, dead, 3 * unit);
  // Queue a real deferred retirement while shutdown admission is closed, then
  // reopen it before exercising the independent snapshot quota state.
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, dead);
  objects->LeaveDraining();
  objects->SetSnapshotQuotaDeferred(true);
  ASSERT_FALSE(objects->IsDraining());
  ASSERT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1);
  ASSERT_FALSE(objects->HasCandidateBudget());
  const auto next = RaftObjectStorageTestPeer::NextObject(*objects);
  ASSERT_EQ(CollectRemoved(*objects, 1), 1);
  ExpectRemoved(*storage, space, dead);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0);
  ASSERT_TRUE(objects->HasCandidateBudget());
  EXPECT_FALSE(RaftObjectStorageTestPeer::TryCandidate(*objects));
  for (int step = 0; step < 20; ++step) objects->Collect(1);
  EXPECT_FALSE(ObjectLogStoreTestPeer::Active(*log));
  EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
  // Dead spans have been unmapped even while deferred; a real relocation is
  // now eligible, proving the preceding lack of jobs was the quota gate.
  objects->SetSnapshotQuotaDeferred(false);
  ASSERT_TRUE(log->Maintain());
  ASSERT_TRUE(ObjectLogStoreTestPeer::Active(*log));
  ASSERT_TRUE(log->Maintain());  // Read.
  ASSERT_TRUE(log->Maintain());  // Create with the released ownership slot.
  const auto entries = ObjectLogStoreTestPeer::ReadAll(*log);
  const auto index = log->Last() + 1;
  log->Replace(index, {{1, index, 1, EntryType::NOOP, {}}});  // Invalidate existing job.
  objects->SetSnapshotQuotaDeferred(true);
  ASSERT_TRUE(log->Maintain());  // Existing Step::Retire must still progress.
  EXPECT_FALSE(ObjectLogStoreTestPeer::Active(*log));
  EXPECT_EQ(CollectRemoved(*objects, 1), 1);
  EXPECT_TRUE(objects->HasCandidateBudget());
  const auto after = ObjectLogStoreTestPeer::ReadAll(*log);
  EXPECT_TRUE(std::equal(entries.begin(), entries.end(), after.begin()));
  storage->Close();
}

TEST(FinalPerformanceTest, R2DistributedQuotaDefersWritesResumeSnapshotAndRestartClears) {
  auto port = []() -> uint16_t {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("socket");
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (bind(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0) {
      close(fd);
      throw std::runtime_error("bind");
    }
    socklen_t size = sizeof(address);
    if (getsockname(fd, reinterpret_cast<sockaddr *>(&address), &size) != 0) {
      close(fd);
      throw std::runtime_error("getsockname");
    }
    close(fd);
    return ntohs(address.sin_port);
  };
  RetirementFixture f;
  const auto space = f.config.deployment_.space_;
  f.config.deployment_.raft_.max_owned_objects_ = 2;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    storage->Close();
  }
  const std::array<uint16_t, 3> raft_ports{port(), port(), port()};
  const std::array<uint16_t, 3> client_ports{port(), port(), port()};
  auto config = [&](NodeId id) {
    auto cfg = RetirementNodeConfig(f);
    cfg.node_id_ = id;
    cfg.group_id_ = "r2-quota";
    cfg.data_directory_ = f.root / ("member-" + std::to_string(id));
    cfg.raft_listen_ = {"127.0.0.1", raft_ports[id - 1]};
    cfg.client_listen_ = {"127.0.0.1", client_ports[id - 1]};
    cfg.peers_.clear();
    for (NodeId peer = 1; peer <= 3; ++peer)
      if (peer != id) cfg.peers_[peer] = {{"127.0.0.1", raft_ports[peer - 1]}, {"127.0.0.1", client_ports[peer - 1]}};
    cfg.tick_interval_ms_ = 5;
    cfg.heartbeat_interval_ms_ = 25;
    cfg.election_timeout_min_ms_ = id == 1 ? 80 : 600;
    cfg.election_timeout_max_ms_ = id == 1 ? 140 : 900;
    if (id != 1) cfg.object_storage_.reset();
    if (id == 1) cfg.snapshot_threshold_entries_ = 2;
    return cfg;
  };
  auto node = DistributedNode::Open(config(1));
  auto peer2 = DistributedNode::Open(config(2));
  auto peer3 = DistributedNode::Open(config(3));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  const auto filler = RaftObjectStorageTestPeer::Candidate(*objects);
  RaftObjectStorageTestPeer::AppendBody(*objects, filler, 8192);
  peer2->Start();
  peer3->Start();
  node->Start();
  ASSERT_TRUE(AwaitRetirement([&] { return node->HandleRequest(ClientStatusRequestV1{1}).leader_ready_; }));
  storage->SetStoreMaintenance({});
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{93, 1, "CREATE TABLE r2(id int PRIMARY KEY);"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::QuotaDeferred(*node); }));
  EXPECT_TRUE(objects->SnapshotQuotaDeferred());
  EXPECT_FALSE(objects->IsDraining());
  EXPECT_FALSE(objects->HasCandidateBudget());
  EXPECT_FALSE(DistributedNodeTestPeer::SnapshotBuilding(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::SnapshotDraining(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::ProtocolStopped(*node));
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{93, 2, "INSERT INTO r2 VALUES (1);"}).status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1, true}).status_, ClientResponseStatus::OK);
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_TRUE(DistributedNodeTestPeer::QuotaDeferred(*node));
  {
    // Keep the protocol from observing the free slot until we verify that
    // optional maintenance cannot take it away from the deferred snapshot.
    auto lock = DistributedNodeTestPeer::LockIdle(*node);
    RaftObjectStorageTestPeer::Retire(*objects, filler);
    ASSERT_EQ(CollectRemoved(*objects, 1), 1);
    ExpectRemoved(*storage, space, filler);
    ASSERT_TRUE(objects->HasCandidateBudget());
    EXPECT_FALSE(RaftObjectStorageTestPeer::TryCandidate(*objects));
    const auto next = RaftObjectStorageTestPeer::NextObject(*objects);
    for (int turn = 0; turn < 10; ++turn) objects->Collect(1);
    EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next);
  }
  // No explicit CreateSnapshot call: the normal threshold path must retry.
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::SnapshotFinished(*node, 3); }));
  EXPECT_FALSE(DistributedNodeTestPeer::QuotaDeferred(*node));
  EXPECT_FALSE(objects->SnapshotQuotaDeferred());
  // The published boundary retired the old log segment; reclaim it before
  // the next foreground append needs a new segment.
  ASSERT_EQ(CollectRemoved(*objects, 1), 1);
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{93, 3, "INSERT INTO r2 VALUES (2);"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{93, 4, "INSERT INTO r2 VALUES (3);"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::QuotaDeferred(*node); }));
  node->Stop();
  EXPECT_FALSE(DistributedNodeTestPeer::QuotaDeferred(*node));
  EXPECT_FALSE(objects->SnapshotQuotaDeferred());
  // Keep the unchanged full quota from immediately causing a new deferral;
  // this checks the actual same-instance lifecycle rather than a fresh open.
  DistributedNodeTestPeer::SnapshotThreshold(*node, 10000);
  node->Start();
  EXPECT_FALSE(DistributedNodeTestPeer::QuotaDeferred(*node));
  EXPECT_FALSE(objects->SnapshotQuotaDeferred());
  EXPECT_FALSE(DistributedNodeTestPeer::SnapshotDraining(*node));
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{93, 5, "INSERT INTO r2 VALUES (4);"}).status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  node->Stop();
  peer2->Stop();
  peer3->Stop();
}

TEST(FinalPerformanceTest, RetirementCancelAcceptedBeforeJournalThenDraining) {
  for (bool built : {false, true}) {
    SCOPED_TRACE(built);
    RetirementFixture f;
    f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
    f.config.deployment_.storage_.transactions_->max_requests_ = 1;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    auto snapshots = SnapshotStore::OpenObjects(objects);
    auto log = LogStore::OpenObjects(objects, 0, 0, 0);
    const ReplicatedLogEntry entry{1, 1, 3, EntryType::KV_COMMAND,
                                   KvCommandCodec::Encode({1, KvOperation::PUT, "retained", "value"})};
    log->Append({entry});
    log->AdvanceCommittedIndex(1);
    CapturedKv machine;
    machine.Apply(entry);
    const auto published = snapshots->Capture(1, 3, machine);
    const auto bytes = snapshots->Input(published).Read(0, published.payload_size_);
    RetirementPressure pressure(storage);
    auto candidate = snapshots->PrepareCapture(2, 3, machine);
    ASSERT_TRUE(candidate);
    if (built) candidate->build_();
    const auto owners = storage->Objects().Controls({space, 4}, 0, 10);
    const auto object = owners.back().item_;
    const auto baseline = RaftObjectStorageTestPeer::Owned(*objects) - 1;
    pressure.Saturate();
    auto cancelled = std::async(std::launch::async, [&] { candidate->cancel_(); });
    EXPECT_EQ(cancelled.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    // Full proves cancel_ owns an Accepted ticket; no other ordinary submitter
    // is active. Pressure pins remain held until cancellation has completed.
    ObjectTransaction probe{{}, {{{space, 9}, 2, std::vector<std::byte>{std::byte{1}}}}};
    auto rejected = storage->SubmitObjects(probe);
    EXPECT_EQ(rejected.admission_, IOAdmission::Full);
    objects->EnterDraining();
    EXPECT_EQ(cancelled.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    pressure.Release();  // Also lets a failing implementation unwind under timeout 60.
    EXPECT_NO_THROW(cancelled.get());
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + 1);
    EXPECT_EQ(objects->Collect(1), 0);
    snapshots->EnterDraining();
    snapshots->LeaveDraining();
    EXPECT_TRUE(objects->IsDraining());
    objects->LeaveDraining();
    EXPECT_EQ(objects->Collect(1), 1);  // Mark + physical Remove in the same turn.
    ExpectRemoved(*storage, space, object);
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
    EXPECT_EQ(snapshots->Latest()->snapshot_id_, published.snapshot_id_);
    EXPECT_EQ(snapshots->Input(published).Read(0, published.payload_size_), bytes);
    ASSERT_TRUE(log->EntryAt(1));
    EXPECT_EQ(log->EntryAt(1)->payload_, entry.payload_);
    EXPECT_FALSE(storage->State().object_error_);
    storage->Close();
  }
}

TEST(FinalPerformanceTest, RetirementTinyBudgetStopStartRestoresBackgroundProgress) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 2;
  f.config.deployment_.storage_.transactions_->max_requests_ = 1;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  auto &snapshots = DistributedNodeTestPeer::Snapshots(*node);
  CapturedKv machine;
  const auto baseline = RaftObjectStorageTestPeer::Owned(*objects);
  EXPECT_EQ(baseline, 0);
  node->Start();
  std::vector<uint64_t> candidates;
  for (size_t round = 0; round < 2; ++round) {
    // Keep the previous deferred candidates queued while admitting the next
    // foreground candidate; only maintenance registration is paused here.
    storage->SetStoreMaintenance({});
    auto capture = snapshots.PrepareCapture(1, 3, machine);
    ASSERT_TRUE(capture);
    candidates.push_back(storage->Objects().Controls({f.config.deployment_.space_, 4}, 0, 10).back().item_);
    auto held = HoldRetirementLane(*storage, f.config.deployment_.space_);
    capture->cancel_();
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + round + 1);
    node->Stop();
    EXPECT_TRUE(objects->IsDraining());
    DistributedNodeTestPeer::NestedDrain(*node);
    EXPECT_TRUE(objects->IsDraining());  // Drain cannot release Stop's outer owner.
    node->Stop();
    node->Start();
    EXPECT_FALSE(objects->IsDraining());
    // Full persists across Start, so the registration wake cannot retire yet.
    EXPECT_EQ(objects->Collect(0), 0);
    storage->SetStoreMaintenance({});
  }
  EXPECT_THROW(snapshots.PrepareCapture(1, 3, machine), ObjectOwnershipQuotaBusy);
  // Repeated shutdown does not add depth. Start must release exactly one owner.
  node->Stop();
  node->Stop();
  node->Start();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (RaftObjectStorageTestPeer::Owned(*objects) != baseline && std::chrono::steady_clock::now() < deadline)
    std::this_thread::yield();
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  for (auto object : candidates) ExpectRemoved(*storage, f.config.deployment_.space_, object);
  storage->SetStoreMaintenance({});
  const auto published = snapshots.Capture(1, 3, machine);
  EXPECT_EQ(snapshots.Latest()->snapshot_id_, published.snapshot_id_);
  node->Stop();
}

TEST(FinalPerformanceTest, RetirementDeferredBusyAndIdempotentAfterRetiredOrRemoved) {
  RetirementFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  const auto space = f.config.deployment_.space_;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  node->Start();
  storage->SetStoreMaintenance({});
  RetirementPressure pressure(storage);
  const auto object = RaftObjectStorageTestPeer::Candidate(*objects);
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, object);
  RaftObjectStorageTestPeer::Retire(*objects, object);
  objects->LeaveDraining();
  pressure.Saturate();
  EXPECT_THROW(storage->Objects().Control({space, 4}, object), MetadataCommitBusy);
  EXPECT_EQ(objects->Collect(1), 0);
  node->Stop();  // A second shutdown while the deferred lookup is Busy.
  RaftObjectStorageTestPeer::Retire(*objects, object);
  node->Start();
  storage->SetStoreMaintenance({});
  EXPECT_EQ(objects->Collect(1), 0);
  pressure.Release();
  // Another completed retirement makes the queued item redundant.
  RaftObjectStorageTestPeer::Retire(*objects, object);
  EXPECT_EQ(objects->Collect(1), 1);
  ExpectRemoved(*storage, space, object);
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, object);
  RaftObjectStorageTestPeer::Retire(*objects, object);
  objects->LeaveDraining();
  EXPECT_EQ(objects->Collect(1), 0);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), 0);
  const auto next = RaftObjectStorageTestPeer::Candidate(*objects);
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, next);
  objects->LeaveDraining();
  EXPECT_EQ(objects->Collect(1), 1);  // Deleted stale item cannot starve the next.
  EXPECT_FALSE(storage->State().object_error_);
  // Registration must wake even when the configured periodic interval is 1 h.
  std::promise<void> called;
  auto wake = called.get_future();
  std::atomic<bool> once{false};
  storage->SetStoreMaintenance([&] { if (!once.exchange(true)) called.set_value(); });
  EXPECT_EQ(wake.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  storage->SetStoreMaintenance({});
  // Optional creation must not wait on a foreground allocation lock.
  auto allocation = RaftObjectStorageTestPeer::AllocationLock(*objects);
  auto tried = std::async(std::launch::async, [&] { return RaftObjectStorageTestPeer::TryCandidate(*objects); });
  EXPECT_EQ(tried.wait_for(std::chrono::milliseconds(20)), std::future_status::ready);
  allocation.unlock();
  EXPECT_FALSE(tried.get());
  node->Stop();
}

TEST(FinalPerformanceTest, RetirementOpenRecoversDeferredCandidatesAndExactBudget) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 2;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  std::vector<uint64_t> candidates;
  for (size_t i = 0; i < 2; ++i) candidates.push_back(RaftObjectStorageTestPeer::Candidate(*objects));
  EXPECT_THROW(RaftObjectStorageTestPeer::Candidate(*objects), ObjectOwnershipQuotaBusy);
  objects->EnterDraining();
  for (auto object : candidates) RaftObjectStorageTestPeer::Retire(*objects, object);
  objects.reset();  // No same-instance Start or in-memory deferred queue survives.
  storage->Close();
  storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
  storage->Open();
  objects = RaftObjectStorage::Open(storage, space, f.config.deployment_.raft_);
  EXPECT_EQ(CollectRemoved(*objects, 2), 2);
  for (auto object : candidates) ExpectRemoved(*storage, space, object);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), 0);
  for (size_t i = 0; i < candidates.size(); ++i) EXPECT_NO_THROW(RaftObjectStorageTestPeer::Candidate(*objects));
  EXPECT_THROW(RaftObjectStorageTestPeer::Candidate(*objects), ObjectOwnershipQuotaBusy);
  storage->Close();
}

TEST(FinalPerformanceTest, RetirementReceiveFullAndDeltaCancellationUnderPressure) {
  for (bool delta : {false, true}) {
    SCOPED_TRACE(delta);
    RetirementFixture f;
    f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
    f.config.deployment_.storage_.transactions_->max_requests_ = 1;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    auto snapshots = SnapshotStore::OpenObjects(objects);
    auto files = std::make_shared<PosixDurableStorage>();
    auto directory = NodeDirectory::Open(f.root / "business", files);
    auto machine = BusTubRaftStateMachine::OpenObjectPages(
        directory.get(), files, 64, {storage, {256, {space, 5}}, f.config.deployment_.pages_->cache_});
    ApplySql(*machine, 1, "CREATE TABLE t(id int PRIMARY KEY);");
    ASSERT_TRUE(machine->RequestCheckpoint(1, 3));
    machine->DrainCheckpoint();
    const auto base = snapshots->Capture(1, 3, *machine);
    const auto baseline = RaftObjectStorageTestPeer::Owned(*objects);
    RetirementPressure pressure(storage);
    auto target = base;
    target.snapshot_id_ = "incoming-two";
    target.last_included_index_ = 2;
    if (delta) {
      ASSERT_TRUE(snapshots->BeginDelta(target, base, 17));
    } else {
      EXPECT_EQ(snapshots->StageChunk({target.snapshot_id_, 2, 3, 0, target.payload_size_, target.payload_checksum_,
                                       false, std::vector<std::byte>(1, std::byte{0})}).status_,
                SnapshotStageStatus::IN_PROGRESS);
    }
    const auto owners = storage->Objects().Controls({space, 4}, 0, 10);
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + (delta ? 2 : 1));
    pressure.Saturate();
    auto cancelled = std::async(std::launch::async, [&] { snapshots->CancelStaged(target.snapshot_id_); });
    EXPECT_EQ(cancelled.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    objects->EnterDraining();
    EXPECT_EQ(cancelled.wait_for(std::chrono::seconds(2)), std::future_status::ready);
    pressure.Release();
    EXPECT_NO_THROW(cancelled.get());
    EXPECT_FALSE(snapshots->Staged(target.snapshot_id_));
    objects->LeaveDraining();
    EXPECT_EQ(CollectRemoved(*objects, delta ? 2 : 1), delta ? 2 : 1);
    EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
    for (size_t i = baseline; i < owners.size(); ++i) ExpectRemoved(*storage, space, owners[i].item_);
    EXPECT_EQ(snapshots->Latest()->snapshot_id_, base.snapshot_id_);
    EXPECT_FALSE(storage->State().object_error_);
    machine.reset();
    storage->Close();
  }
}
TEST(FinalPerformanceTest, RetirementMaintenanceAppendKeepsDurablePrefixOnNoSpace) {
  RetirementFixture f;
  const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
  f.config.deployment_.raft_.io_chunk_bytes_ = unit;
  f.config.deployment_.storage_.transactions_->max_requests_ = 1;
  const auto start = f.config.layout_.regions_[2].Offset();
  f.config.layout_.regions_[2] = *StorageByteRange::Create(start, 2 * unit);
  f.config.layout_.capacity_ = start + 2 * unit;
  std::filesystem::resize_file(f.config.deployment_.storage_.device_path_, f.config.layout_.capacity_);
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  const auto object = RaftObjectStorageTestPeer::Candidate(*objects);
  std::vector<std::byte> bytes(3 * unit, std::byte{7});
  size_t offset = 0;
  auto held = HoldRetirementLane(*storage, space);
  EXPECT_FALSE(RaftObjectStorageTestPeer::TryAppend(*objects, object, bytes, offset));
  EXPECT_EQ(offset, 0);
  held.ticket_.reset();
  bool no_space = false;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!no_space && std::chrono::steady_clock::now() < deadline) {
    try {
      EXPECT_FALSE(RaftObjectStorageTestPeer::TryAppend(*objects, object, bytes, offset));
    } catch (const AllocationError &error) {
      EXPECT_EQ(error.Code(), AllocationErrorCode::NoSpace);
      no_space = true;
    }
    std::this_thread::yield();
  }
  EXPECT_TRUE(no_space);
  EXPECT_EQ(offset, 2 * unit);
  EXPECT_EQ(storage->Objects().Describe({space, object}).size_, offset);
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, object);
  objects->LeaveDraining();
  EXPECT_EQ(CollectRemoved(*objects, 1), 1);
  ExpectRemoved(*storage, space, object);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), 0);
  EXPECT_FALSE(storage->State().object_error_);
  storage->Close();
}

TEST(FinalPerformanceTest, RetirementMaintenanceCallbackAcceptedBeforeJournalStopThenStartServes) {
  auto alloc_port = []() -> uint16_t {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("cannot allocate test port");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
      close(fd);
      throw std::runtime_error("cannot bind test port");
    }
    socklen_t len = sizeof(addr);
    if (getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0) {
      close(fd);
      throw std::runtime_error("cannot inspect test port");
    }
    const uint16_t port = ntohs(addr.sin_port);
    close(fd);
    return port;
  };
  RetirementFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  f.config.deployment_.storage_.transactions_->max_requests_ = 1;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
  const auto space = f.config.deployment_.space_;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    storage->Close();
  }
  const std::array<uint16_t, 3> raft_ports{alloc_port(), alloc_port(), alloc_port()};
  const std::array<uint16_t, 3> client_ports{alloc_port(), alloc_port(), alloc_port()};
  auto make_node_config = [&](NodeId id, bool with_objects) {
    DistributedNodeConfig cfg;
    cfg.node_id_ = id;
    cfg.group_id_ = "retirement-e2e";
    cfg.data_directory_ = f.root / ("node-" + std::to_string(id));
    cfg.raft_listen_ = {"127.0.0.1", raft_ports[id - 1]};
    cfg.client_listen_ = {"127.0.0.1", client_ports[id - 1]};
    for (NodeId peer = 1; peer <= 3; ++peer) {
      if (peer == id) continue;
      cfg.peers_[peer] = {{"127.0.0.1", raft_ports[peer - 1]}, {"127.0.0.1", client_ports[peer - 1]}};
    }
    cfg.heartbeat_interval_ms_ = 25;
    cfg.tick_interval_ms_ = 5;
    cfg.election_timeout_min_ms_ = with_objects ? 80 : 600;
    cfg.election_timeout_max_ms_ = with_objects ? 140 : 900;
    if (with_objects) cfg.object_storage_ = f.config.deployment_;
    return cfg;
  };
  auto node = DistributedNode::Open(make_node_config(1, true));
  auto peer2 = DistributedNode::Open(make_node_config(2, false));
  auto peer3 = DistributedNode::Open(make_node_config(3, false));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  auto &snapshots = DistributedNodeTestPeer::Snapshots(*node);
  auto wait_leader = [&]() -> ClientResponseV1 {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto status = node->HandleRequest(ClientStatusRequestV1{1});
      if (status.leader_ready_) return status;
      std::this_thread::yield();
    }
    return node->HandleRequest(ClientStatusRequestV1{1});
  };
  peer2->Start();
  peer3->Start();
  node->Start();
  ASSERT_TRUE(wait_leader().leader_ready_);
  EXPECT_EQ(node->HandleRequest(ClientWriteRequestV1{11, 1, "CREATE TABLE t(id int PRIMARY KEY, v int);"}).status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_EQ(node->HandleRequest(ClientWriteRequestV1{11, 2, "INSERT INTO t VALUES (1, 100);"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto status_before = wait_leader();
  ASSERT_GE(status_before.published_applied_index_, 2U);
  node->Stop();  // Quiesce TickLoop & maintenance; objects->IsDraining() is active.
  objects->LeaveDraining();  // Offline fixture setup explicitly permits candidate creation.
  const auto published = snapshots.Capture(status_before.published_applied_index_, status_before.term_,
                                           DistributedNodeTestPeer::StateMachine(*node));
  objects->EnterDraining();
  const auto published_bytes = snapshots.Input(published).Read(0, published.payload_size_);
  const auto baseline = RaftObjectStorageTestPeer::Owned(*objects);
  // Flush first, then force a leaf split (dirtying root) and create candidate
  // (dirtying OWNERS leaf) without Writeback so header, root, and OWNERS leaf
  // are all pending (non-evictable) while saturating max_live_pages_.
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  for (uint64_t k = 0; k < 6; ++k) {
    Durable(storage->Commit(storage->Read(), {{{77, 0, k}, std::vector<std::byte>(3500, std::byte{1})}}));
  }
  const auto candidate = RaftObjectStorageTestPeer::Candidate(*objects);
  RaftObjectStorageTestPeer::Retire(*objects, candidate);  // Deferred while draining.
  ASSERT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + 1);
  ASSERT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  // Saturate remaining live pages on an unused Control key in the OWNERS leaf.
  const MetadataKey sibling_key{(uint64_t{7} << 56) | space, 9, 2};
  std::vector<MetadataSnapshot> pressure_pins;
  bool saturated = false;
  for (uint64_t i = 0; i < 64; ++i) {
    pressure_pins.push_back(storage->Read());
    try {
      Durable(storage->Commit(storage->Read(),
                              {{sibling_key, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
    } catch (const MetadataCommitBusy &) {
      saturated = true;
      break;
    }
  }
  ASSERT_TRUE(saturated);
  ASSERT_TRUE(storage->Objects().Control({space, 4}, candidate));
  node->Start();  // Registers the real SetStoreMaintenance callback and wakes GarbageLoop immediately.
  // Deterministic barrier (no sleep, no destructive probe): wait until the real
  // maintenance thread holds an Accepted ticket blocked in CommitLoop before Journal.
  const auto barrier_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while ((RaftObjectStorageTestPeer::InFlightTryCommits(*objects) == 0 ||
          RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects) == 0) &&
         std::chrono::steady_clock::now() < barrier_deadline) {
    std::this_thread::yield();
  }
  ASSERT_GT(RaftObjectStorageTestPeer::InFlightTryCommits(*objects), 0U);
  ASSERT_GT(RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects), 0U);
  // Stop must return promptly while pressure is STILL held (SetStoreMaintenance({})
  // cancels the pre-Journal maintenance ticket via EnterDraining()).
  auto stop = std::async(std::launch::async, [&] { node->Stop(); });
  EXPECT_EQ(stop.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  pressure_pins.clear();  // Also guarantees clean unwind on failure under timeout.
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  EXPECT_NO_THROW(stop.get());
  EXPECT_EQ(RaftObjectStorageTestPeer::InFlightTryCommits(*objects), 0U);
  EXPECT_TRUE(objects->IsDraining());
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + 1);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  // Same-instance restart must recover the deferred candidate, preserve the old
  // snapshot, and continue serving live client writes and linearizable reads.
  node->Start();
  const auto recover_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while ((RaftObjectStorageTestPeer::Owned(*objects) != baseline ||
          RaftObjectStorageTestPeer::DeferredCount(*objects) != 0) &&
         std::chrono::steady_clock::now() < recover_deadline) {
    std::this_thread::yield();
  }
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  ExpectRemoved(*storage, space, candidate);
  // Wait for cluster leader (node 1, or forward if a peer won while node 1 was stopped)
  // and verify node 1 serves live reads/writes cleanly without error.
  DistributedNode *leader = nullptr;
  const auto leader_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!leader && std::chrono::steady_clock::now() < leader_deadline) {
    for (auto *n : {node.get(), peer2.get(), peer3.get()}) {
      if (n->HandleRequest(ClientStatusRequestV1{1}).leader_ready_) {
        leader = n;
        break;
      }
    }
    std::this_thread::yield();
  }
  ASSERT_NE(leader, nullptr);
  EXPECT_EQ(leader->HandleRequest(ClientWriteRequestV1{11, 3, "INSERT INTO t VALUES (2, 200);"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto linear_read = leader->HandleRequest(
      ClientReadRequestV1{5, ClientReadConsistency::LINEARIZABLE, "SELECT id, v FROM t ORDER BY id;"});
  ASSERT_EQ(linear_read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(linear_read.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "100"}, {"2", "200"}}));
  // Wait until restarted node 1 applies the new write and serves the updated row.
  const auto apply_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  ClientResponseV1 read;
  while (std::chrono::steady_clock::now() < apply_deadline) {
    read = node->HandleRequest(ClientReadRequestV1{4, ClientReadConsistency::STALE, "SELECT id, v FROM t ORDER BY id;"});
    if (read.status_ == ClientResponseStatus::OK &&
        ClientQueryResultCodec::Decode(read.payload_).rows_.size() == 2U) {
      break;
    }
    std::this_thread::yield();
  }
  ASSERT_EQ(read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(read.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "100"}, {"2", "200"}}));
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  node->Stop();
  peer2->Stop();
  peer3->Stop();
  ASSERT_TRUE(snapshots.Latest());
  EXPECT_EQ(snapshots.Latest()->snapshot_id_, published.snapshot_id_);
  EXPECT_EQ(snapshots.Input(published).Read(0, published.payload_size_), published_bytes);
}

TEST(FinalPerformanceTest, RetirementPrepareCaptureCancelledBeforeJournalThenRestartServes) {
  auto alloc_port = []() -> uint16_t {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) throw std::runtime_error("cannot allocate test port");
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
      close(fd);
      throw std::runtime_error("cannot bind test port");
    }
    socklen_t len = sizeof(addr);
    if (getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) != 0) {
      close(fd);
      throw std::runtime_error("cannot inspect test port");
    }
    const uint16_t port = ntohs(addr.sin_port);
    close(fd);
    return port;
  };
  RetirementFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  f.config.deployment_.storage_.transactions_->max_requests_ = 1;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
  const auto space = f.config.deployment_.space_;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    storage->Close();
  }
  const std::array<uint16_t, 3> raft_ports{alloc_port(), alloc_port(), alloc_port()};
  const std::array<uint16_t, 3> client_ports{alloc_port(), alloc_port(), alloc_port()};
  auto make_node_config = [&](NodeId id, bool with_objects) {
    DistributedNodeConfig cfg;
    cfg.node_id_ = id;
    cfg.group_id_ = "retirement-e2e";
    cfg.data_directory_ = f.root / ("node-" + std::to_string(id));
    cfg.raft_listen_ = {"127.0.0.1", raft_ports[id - 1]};
    cfg.client_listen_ = {"127.0.0.1", client_ports[id - 1]};
    for (NodeId peer = 1; peer <= 3; ++peer) {
      if (peer == id) continue;
      cfg.peers_[peer] = {{"127.0.0.1", raft_ports[peer - 1]}, {"127.0.0.1", client_ports[peer - 1]}};
    }
    cfg.heartbeat_interval_ms_ = 25;
    cfg.tick_interval_ms_ = 5;
    cfg.election_timeout_min_ms_ = with_objects ? 80 : 600;
    cfg.election_timeout_max_ms_ = with_objects ? 140 : 900;
    if (with_objects) cfg.object_storage_ = f.config.deployment_;
    return cfg;
  };
  auto node = DistributedNode::Open(make_node_config(1, true));
  auto peer2 = DistributedNode::Open(make_node_config(2, false));
  auto peer3 = DistributedNode::Open(make_node_config(3, false));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  auto &snapshots = DistributedNodeTestPeer::Snapshots(*node);
  auto wait_leader = [&]() -> ClientResponseV1 {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto status = node->HandleRequest(ClientStatusRequestV1{1});
      if (status.leader_ready_) return status;
      std::this_thread::yield();
    }
    return node->HandleRequest(ClientStatusRequestV1{1});
  };
  peer2->Start();
  peer3->Start();
  node->Start();
  ASSERT_TRUE(wait_leader().leader_ready_);
  EXPECT_EQ(node->HandleRequest(ClientWriteRequestV1{11, 1, "CREATE TABLE t(id int PRIMARY KEY, v int);"}).status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_EQ(node->HandleRequest(ClientWriteRequestV1{11, 2, "INSERT INTO t VALUES (1, 100);"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto status_before = wait_leader();
  ASSERT_GE(status_before.published_applied_index_, 2U);
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::RequestSnapshot(*node); }));
  ASSERT_TRUE(AwaitRetirement([&] {
    return DistributedNodeTestPeer::SnapshotFinished(*node, status_before.published_applied_index_);
  }));
  const auto published = *snapshots.Latest();
  const auto published_bytes = snapshots.Input(published).Read(0, published.payload_size_);
  // Advance the capture boundary without changing the two-row assertion below.
  ASSERT_EQ(node->HandleRequest(ClientWriteRequestV1{11, 3, "UPDATE t SET v = 100 WHERE id = 1;"}).status_,
            ClientResponseStatus::COMMITTED);
  storage->SetStoreMaintenance({});
  auto protocol_lock = DistributedNodeTestPeer::LockIdle(*node);
  const auto baseline = RaftObjectStorageTestPeer::Owned(*objects);
  // Flush, then split a leaf and rewrite OWNERS without Writeback so the
  // root and ownership path stay hot while max_live_pages_ is saturated.
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  for (uint64_t k = 0; k < 6; ++k) {
    Durable(storage->Commit(storage->Read(), {{{77, 0, k}, std::vector<std::byte>(3500, std::byte{1})}}));
  }
  // Rewrite the existing ownership record to keep the OWNERS path dirty/hot.
  const auto owner = storage->Objects().Controls({space, 4}, 0, 1).front();
  ObjectTransaction hot{{}, {{{space, 4}, owner.item_, owner.value_}}};
  auto heated = storage->SubmitObjects(hot);
  ASSERT_EQ(heated.admission_, IOAdmission::Accepted);
  heated.ticket_->Wait();
  Durable(heated.ticket_->Result());
  heated.ticket_.reset();
  // Saturate remaining live pages on a sibling Control key in the OWNERS leaf.
  const MetadataKey sibling_key{(uint64_t{7} << 56) | space, 9, 2};
  std::vector<MetadataSnapshot> pressure_pins;
  bool saturated = false;
  for (uint64_t i = 0; i < 64; ++i) {
    pressure_pins.push_back(storage->Read());
    try {
      Durable(storage->Commit(storage->Read(),
                              {{sibling_key, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
    } catch (const MetadataCommitBusy &) {
      saturated = true;
      break;
    }
  }
  ASSERT_TRUE(saturated);

  ASSERT_TRUE(DistributedNodeTestPeer::RequestSnapshotLocked(*node));
  protocol_lock.unlock();
  const bool waiting = AwaitRetirement([&] {
    return RaftObjectStorageTestPeer::InFlightTryCommits(*objects) > 0 &&
           RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects) > 0;
  });
  EXPECT_TRUE(waiting) << "in_flight=" << RaftObjectStorageTestPeer::InFlightTryCommits(*objects)
                       << " meta_waits=" << RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects)
                       << " full_retries=" << RaftObjectStorageTestPeer::CandidateFullRetries(*objects)
                       << " building=" << DistributedNodeTestPeer::SnapshotBuilding(*node);
  EXPECT_EQ(DistributedNodeTestPeer::StateMachine(*node).RaftSnapshotProgress().phase_, SnapshotPhase::None);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  auto stop = std::async(std::launch::async, [&] { node->Stop(); });
  const auto stopped = stop.wait_for(std::chrono::seconds(2));
  EXPECT_EQ(stopped, std::future_status::ready);
  if (stopped != std::future_status::ready) pressure_pins.clear();  // Failure cleanup only.
  EXPECT_NO_THROW(stop.get());
  EXPECT_EQ(RaftObjectStorageTestPeer::InFlightTryCommits(*objects), 0U);
  EXPECT_EQ(RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects), 0U);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  EXPECT_FALSE(DistributedNodeTestPeer::SnapshotBuilding(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::ProtocolStopped(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_EQ(DistributedNodeTestPeer::StateMachine(*node).RaftSnapshotProgress().phase_, SnapshotPhase::None);
  ASSERT_TRUE(snapshots.Latest());
  EXPECT_EQ(snapshots.Latest()->snapshot_id_, published.snapshot_id_);
  pressure_pins.clear();
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  EXPECT_EQ(snapshots.Input(published).Read(0, published.payload_size_), published_bytes);
  node->Start();
  // Wait for cluster leader (node 1, or forward if a peer won while node 1 was stopped)
  // and verify node 1 serves live reads/writes cleanly without error.
  DistributedNode *leader = nullptr;
  const auto leader_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!leader && std::chrono::steady_clock::now() < leader_deadline) {
    for (auto *n : {node.get(), peer2.get(), peer3.get()}) {
      if (n->HandleRequest(ClientStatusRequestV1{1}).leader_ready_) {
        leader = n;
        break;
      }
    }
    std::this_thread::yield();
  }
  ASSERT_NE(leader, nullptr);
  EXPECT_EQ(leader->HandleRequest(ClientWriteRequestV1{11, 4, "INSERT INTO t VALUES (2, 200);"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto linear_read = leader->HandleRequest(
      ClientReadRequestV1{5, ClientReadConsistency::LINEARIZABLE, "SELECT id, v FROM t ORDER BY id;"});
  ASSERT_EQ(linear_read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(linear_read.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "100"}, {"2", "200"}}));
  // Wait until restarted node 1 applies the new write and serves the updated row.
  const auto apply_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  ClientResponseV1 read;
  while (std::chrono::steady_clock::now() < apply_deadline) {
    read = node->HandleRequest(ClientReadRequestV1{4, ClientReadConsistency::STALE, "SELECT id, v FROM t ORDER BY id;"});
    if (read.status_ == ClientResponseStatus::OK &&
        ClientQueryResultCodec::Decode(read.payload_).rows_.size() == 2U) {
      break;
    }
    std::this_thread::yield();
  }
  ASSERT_EQ(read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(read.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "100"}, {"2", "200"}}));
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  const auto restarted_index = node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_;
  ASSERT_GT(restarted_index, published.last_included_index_);
  ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::RequestSnapshot(*node); }));
  const bool snapshot_finished = AwaitRetirement([&] {
    return DistributedNodeTestPeer::SnapshotFinished(*node, restarted_index);
  });
  if (const auto error = DistributedNodeTestPeer::FatalError(*node)) std::rethrow_exception(error);
  ASSERT_TRUE(snapshot_finished) << "phase=" << static_cast<int>(
      DistributedNodeTestPeer::StateMachine(*node).RaftSnapshotProgress().phase_);
  EXPECT_FALSE(DistributedNodeTestPeer::SnapshotBuilding(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::ProtocolStopped(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_NE(snapshots.Latest()->snapshot_id_, published.snapshot_id_);
  EXPECT_EQ(snapshots.Input(published).Read(0, published.payload_size_), published_bytes);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  node->Stop();
  peer2->Stop();
  peer3->Stop();
}

TEST(FinalPerformanceTest, RetirementPrepareCaptureCancelOnFullAndBeginDeltaReceiveCancel) {
  RetirementFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  f.config.deployment_.storage_.transactions_->max_requests_ = 1;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "business", files);
  auto machine = BusTubRaftStateMachine::OpenObjectPages(
      directory.get(), files, 64, {storage, {256, {space, 5}}, f.config.deployment_.pages_->cache_});
  ApplySql(*machine, 1, "CREATE TABLE t(id int PRIMARY KEY);");
  ASSERT_TRUE(machine->RequestCheckpoint(1, 3));
  machine->DrainCheckpoint();
  const auto base = snapshots->Capture(1, 3, *machine);
  const auto bytes = snapshots->Input(base).Read(0, base.payload_size_);
  const auto baseline = RaftObjectStorageTestPeer::Owned(*objects);
  machine->SetRaftSnapshotProgress(SnapshotPhase::None, 0);
  ASSERT_TRUE(machine->SupportsSharedSnapshot(*storage, 2));
  auto held = HoldRetirementLane(*storage, space);
  // Unsupported machines must return before trying to allocate in the full lane.
  KvStateMachine unsupported;
  EXPECT_FALSE(snapshots->PrepareCapture(2, 3, unsupported));
  const auto retries = RaftObjectStorageTestPeer::CandidateFullRetries(*objects);
  auto capture = std::async(std::launch::async, [&] { return snapshots->PrepareCapture(2, 3, *machine); });
  EXPECT_TRUE(AwaitRetirement([&] { return RaftObjectStorageTestPeer::CandidateFullRetries(*objects) > retries; }));
  EXPECT_EQ(machine->RaftSnapshotProgress().phase_, SnapshotPhase::None);
  EXPECT_EQ(RaftObjectStorageTestPeer::InFlightTryCommits(*objects), 0U);
  objects->EnterDraining();
  EXPECT_EQ(capture.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(capture.get(), ObjectRetryCancelled);
  EXPECT_EQ(machine->RaftSnapshotProgress().phase_, SnapshotPhase::None);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  objects->LeaveDraining();
  // Full receive uses the same cancellable allocation contract.
  const auto receive_retries = RaftObjectStorageTestPeer::CandidateFullRetries(*objects);
  auto receive = std::async(std::launch::async, [&] {
    return snapshots->StageChunk({"incoming-full", 2, 3, 0, base.payload_size_, base.payload_checksum_,
                                  false, std::vector<std::byte>{std::byte{0}}});
  });
  EXPECT_TRUE(AwaitRetirement([&] {
    return RaftObjectStorageTestPeer::CandidateFullRetries(*objects) > receive_retries;
  }));
  objects->EnterDraining();
  EXPECT_EQ(receive.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(receive.get(), ObjectRetryCancelled);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  EXPECT_FALSE(snapshots->Staged("incoming-full"));
  held.ticket_.reset();
  objects->LeaveDraining();

  // Keep the root and ownership path dirty and consume all live-page capacity.
  // Releasing the last retained versions leaves room for body, but not scratch.
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  for (uint64_t k = 0; k < 6; ++k) {
    Durable(storage->Commit(storage->Read(), {{{77, 0, k}, std::vector<std::byte>(3500, std::byte{1})}}));
  }
  const MetadataKey sibling_key{(uint64_t{7} << 56) | space, 9, 2};
  std::vector<MetadataSnapshot> pins;
  bool saturated = false;
  for (uint64_t i = 0; i < 64; ++i) {
    pins.push_back(storage->Read());
    try {
      Durable(storage->Commit(storage->Read(), {{sibling_key, std::vector<std::byte>{static_cast<std::byte>(i + 1)}}}));
    } catch (const MetadataCommitBusy &) {
      saturated = true;
      break;
    }
  }
  ASSERT_TRUE(saturated);
  ASSERT_GT(pins.size(), 6U);
  pins.erase(pins.end() - 6, pins.end());
  pins.push_back(storage->Read());  // Retain the pre-body version through scratch admission.
  auto target = base;
  target.snapshot_id_ = "incoming-delta";
  target.last_included_index_ = 2;
  auto delta = std::async(std::launch::async, [&] { return snapshots->BeginDelta(target, base, 17); });
  const bool scratch_waiting = AwaitRetirement([&] {
    return RaftObjectStorageTestPeer::Owned(*objects) == baseline + 1 &&
           RaftObjectStorageTestPeer::InFlightTryCommits(*objects) > 0 &&
           RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects) > 0;
  });
  EXPECT_TRUE(scratch_waiting) << "owned=" << RaftObjectStorageTestPeer::Owned(*objects)
                               << " live=" << storage->Usage().metadata_.live_bodies_;
  objects->EnterDraining();
  EXPECT_EQ(delta.wait_for(std::chrono::seconds(2)), std::future_status::ready);
  EXPECT_THROW(delta.get(), ObjectRetryCancelled);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline + 1);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  EXPECT_FALSE(snapshots->Staged(target.snapshot_id_));
  const auto body = storage->Objects().Controls({space, 4}, 0, baseline + 1).back().item_;
  pins.clear();
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  objects->LeaveDraining();
  EXPECT_EQ(objects->Collect(1), 1U);
  ExpectRemoved(*storage, space, body);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  EXPECT_EQ(snapshots->Latest()->snapshot_id_, base.snapshot_id_);
  EXPECT_EQ(snapshots->Input(base).Read(0, base.payload_size_), bytes);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  machine.reset();
  storage->Close();
}

TEST(FinalPerformanceTest, RetirementNonTransientNotCommittedPreservesErrorAndStopsRetrying) {
  RetirementFixture f;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  // 1. Real non-transient NotCommitted in Drive::Plan (Remove missing object)
  //    and CommitLoop::Apply (Create already-existing object) must classify as
  //    Failed and preserve the exact original exception, never NotAdmitted.
  const auto missing = RaftObjectStorageTestPeer::Key(*objects, 9999);
  const auto plan_fail = RaftObjectStorageTestPeer::TryCommitDetailed(
      *objects, {{{ObjectOperation::Remove, missing, 0, ObjectSizeMode::Variable, {}}}, {}});
  EXPECT_EQ(plan_fail.result_, RaftObjectStorageTestPeer::TryCommitResult::Failed);
  ASSERT_TRUE(plan_fail.error_);
  EXPECT_THAT([&] { std::rethrow_exception(plan_fail.error_); },
              testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                    ObjectMappingErrorCode::NotFound)));
  const auto existing = RaftObjectStorageTestPeer::Candidate(*objects);
  const auto apply_fail = RaftObjectStorageTestPeer::TryCommitDetailed(
      *objects, {{{ObjectOperation::Create, RaftObjectStorageTestPeer::Key(*objects, existing), 0,
                   ObjectSizeMode::Variable, {}}},
                 {}});
  EXPECT_EQ(apply_fail.result_, RaftObjectStorageTestPeer::TryCommitResult::Failed);
  ASSERT_TRUE(apply_fail.error_);
  EXPECT_THAT([&] { std::rethrow_exception(apply_fail.error_); },
              testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                    ObjectMappingErrorCode::AlreadyExists)));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  // 2. Collect() on gc_cursor_ hitting a real non-transient error rethrows the
  //    original exception and advances gc_cursor_ past the broken entry.
  const auto healthy = RaftObjectStorageTestPeer::Candidate(*objects);
  const auto deferred_cand = RaftObjectStorageTestPeer::Candidate(*objects);  // Kept at status==0 for part 4.
  RaftObjectStorageTestPeer::Retire(*objects, existing);
  RaftObjectStorageTestPeer::Retire(*objects, healthy);
  // Corrupt ONLY `existing` by removing its underlying object body while
  // keeping its OWNERS status==2 row.
  ObjectTransaction strip{{{ObjectOperation::Remove, RaftObjectStorageTestPeer::Key(*objects, existing), 0,
                            ObjectSizeMode::Variable, {}}},
                          {}};
  auto stripped = storage->SubmitObjects(strip);
  ASSERT_EQ(stripped.admission_, IOAdmission::Accepted);
  stripped.ticket_->Wait();
  Durable(stripped.ticket_->Result());
  EXPECT_THAT([&] { objects->Collect(1); },
              testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                    ObjectMappingErrorCode::NotFound)));
  // Cursor advanced past `existing`, so the next Collect(1) cleans `healthy`.
  EXPECT_EQ(objects->Collect(1), 1U);
  ExpectRemoved(*storage, space, healthy);
  // 3. Running Collect(1) through real StoreRound records NotFound in
  //    storage->State().error_ and exits GarbageLoop (no spin).
  std::atomic<size_t> store_calls{0};
  storage->SetStoreMaintenance([&] {
    store_calls.fetch_add(1);
    objects->Collect(1);
  });
  const auto err_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!storage->State().error_ && std::chrono::steady_clock::now() < err_deadline) {
    std::this_thread::yield();
  }
  ASSERT_TRUE(storage->State().error_);
  EXPECT_THAT([&] { std::rethrow_exception(storage->State().error_); },
              testing::Throws<ObjectMappingError>(testing::Property(&ObjectMappingError::Code,
                                                                    ObjectMappingErrorCode::NotFound)));
  const auto calls_after_error = store_calls.load();
  EXPECT_GE(calls_after_error, 1U);
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_EQ(store_calls.load(), calls_after_error);  // GarbageLoop exited; no spin.
  storage->SetStoreMaintenance({});
  // 4. RetireOrDefer() on Failed: exception firewall (no throw), does NOT
  //    re-enqueue into deferred_retire_, records the real failure with
  //    first-error preservation.
  EXPECT_NO_THROW(RaftObjectStorageTestPeer::Retire(*objects, deferred_cand));
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  const auto first_recorded = RaftObjectStorageTestPeer::RecordedError(*objects);
  ASSERT_TRUE(first_recorded);
  EXPECT_THAT([&] { std::rethrow_exception(first_recorded); },
              testing::Throws<MetadataError>(testing::Property(&MetadataError::Code, MetadataErrorCode::NotReady)));
  // First-error preservation: another RetireOrDefer keeps the exact same error.
  EXPECT_NO_THROW(RaftObjectStorageTestPeer::Retire(*objects, existing));
  EXPECT_EQ(RaftObjectStorageTestPeer::RecordedError(*objects), first_recorded);
  // TryCommitDetailed observes the recorded error cleanly without losing it.
  const auto err_sub = RaftObjectStorageTestPeer::TryCommitDetailed(
      *objects, {{}, {RaftObjectStorageTestPeer::Own(*objects, deferred_cand, 2, 2)}});
  EXPECT_EQ(err_sub.result_, RaftObjectStorageTestPeer::TryCommitResult::Error);
  EXPECT_EQ(err_sub.error_, first_recorded);
  // An existing error takes precedence over draining: never enqueue more work.
  // Collect still surfaces the original failure.
  objects->EnterDraining();
  RaftObjectStorageTestPeer::Retire(*objects, deferred_cand);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  objects->LeaveDraining();
  EXPECT_THAT([&] { objects->Collect(1); },
              testing::Throws<MetadataError>(testing::Property(&MetadataError::Code, MetadataErrorCode::NotReady)));
  storage->Close();
}

TEST(FinalPerformanceTest, RetirementSpaceUnavailableDoesNotPoisonMaintainOrCollect) {
  RetirementFixture f;
  const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
  f.config.deployment_.storage_.objects_->max_write_bytes_ = 2 * unit;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  auto log = LogStore::OpenObjects(objects, 0, 0, 0);
  const auto cand = RaftObjectStorageTestPeer::Candidate(*objects);
  const auto retired_tail = RaftObjectStorageTestPeer::Candidate(*objects);
  const auto baseline = RaftObjectStorageTestPeer::Owned(*objects) - 2;
  // 1. Fixed per-request config limit (data write budget exceeded) must classify
  //    as Failed with IsTransientSpace() == false, never SpaceUnavailable.
  const auto static_limit = RaftObjectStorageTestPeer::TryCommitDetailed(
      *objects, {{{ObjectOperation::Append, RaftObjectStorageTestPeer::Key(*objects, cand), 0,
                   ObjectSizeMode::Variable, std::vector<std::byte>(3 * unit, std::byte{5})}},
                 {}});
  EXPECT_EQ(static_limit.result_, RaftObjectStorageTestPeer::TryCommitResult::Failed);
  ASSERT_TRUE(static_limit.error_);
  try {
    std::rethrow_exception(static_limit.error_);
    FAIL() << "expected MetadataError for fixed write budget limit";
  } catch (const MetadataError &e) {
    EXPECT_EQ(e.Code(), MetadataErrorCode::ResourceUnavailable);
    EXPECT_FALSE(e.IsTransientSpace());
  }
  // Prepare a second retired object (`retired_tail`, status==2) behind `cand`
  // so we can verify Collect() does not head-of-line block on `deferred_retire_`.
  RaftObjectStorageTestPeer::Retire(*objects, retired_tail);
  ASSERT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  // 2. Temporary Journal NoSpace -> MetadataError::ResourceUnavailable with
  //    IsTransientSpace() == true -> SpaceUnavailable (not Failed).
  bool exhausted = false;
  for (uint64_t n = 0; n < 4096; ++n) {
    try {
      Durable(storage->Commit(storage->Read(),
                              {{{77, 0, n % 16}, std::vector<std::byte>(3500, static_cast<std::byte>(n & 0xFFU))}}));
      if (n % 8 == 7) {
        while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
      }
    } catch (const MetadataError &e) {
      ASSERT_EQ(e.Code(), MetadataErrorCode::ResourceUnavailable);
      ASSERT_TRUE(e.IsTransientSpace());
      exhausted = true;
      break;
    }
  }
  ASSERT_TRUE(exhausted);
  // Fill any residual tail below 3500 bytes so a tiny 16-byte control commit
  // also hits Journal NoSpace -> MetadataError::ResourceUnavailable.
  for (uint64_t n = 0; n < 512; ++n) {
    try {
      Durable(storage->Commit(storage->Read(),
                              {{{77, 0, 99}, std::vector<std::byte>{static_cast<std::byte>(n & 0xFFU)}}}));
    } catch (const MetadataError &e) {
      ASSERT_EQ(e.Code(), MetadataErrorCode::ResourceUnavailable);
      ASSERT_TRUE(e.IsTransientSpace());
      break;
    }
  }
  const auto sub = RaftObjectStorageTestPeer::TryCommitDetailed(
      *objects, {{}, {RaftObjectStorageTestPeer::Own(*objects, cand, 2, 2)}});
  EXPECT_EQ(sub.result_, RaftObjectStorageTestPeer::TryCommitResult::SpaceUnavailable);
  ASSERT_TRUE(sub.error_);
  try {
    std::rethrow_exception(sub.error_);
    FAIL() << "expected transient MetadataError::ResourceUnavailable";
  } catch (const MetadataError &e) {
    EXPECT_EQ(e.Code(), MetadataErrorCode::ResourceUnavailable);
    EXPECT_TRUE(e.IsTransientSpace());
  }
  EXPECT_FALSE(RaftObjectStorageTestPeer::TryCandidate(*objects));
  RaftObjectStorageTestPeer::Retire(*objects, cand);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  // 3. Anti-head-of-line-blocking under SpaceUnavailable: Collect(1) must keep
  //    `cand` in deferred_retire_, NOT break early, and fall through to both
  //    log maintenance (`log_turn_` flips) and OWNERS scanning (`gc_cursor_`
  //    reaches `retired_tail`).
  const bool turn_before = RaftObjectStorageTestPeer::LogTurn(*objects);
  EXPECT_NO_THROW(objects->Collect(1));
  EXPECT_NE(RaftObjectStorageTestPeer::LogTurn(*objects), turn_before);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  EXPECT_NO_THROW(objects->Collect(1));
  EXPECT_EQ(RaftObjectStorageTestPeer::GcCursor(*objects), retired_tail);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 1U);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  // 4. Checkpoint retires the Journal so space is available again; Collect now
  //    retires and physically removes BOTH `cand` and `retired_tail`.
  while (storage->Writeback(8).outcome_ != MetadataWritebackOutcome::Clean) {}
  ASSERT_EQ(storage->Checkpoint(8).outcome_, MetadataCheckpointOutcome::Durable);
  EXPECT_EQ(CollectRemoved(*objects, 2), 2U);
  EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), baseline);
  ExpectRemoved(*storage, space, cand);
  ExpectRemoved(*storage, space, retired_tail);
  EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
  EXPECT_FALSE(storage->State().error_);
  EXPECT_FALSE(storage->State().object_error_);
  log.reset();
  storage->Close();
}
namespace {
class S2SyncObserver {
 public:
  explicit S2SyncObserver(std::function<bool()> observe) {
    std::atomic_store(&s2_sync_observer, std::make_shared<std::function<bool()>>(std::move(observe)));
  }
  ~S2SyncObserver() { std::atomic_store(&s2_sync_observer, std::shared_ptr<std::function<bool()>>{}); }
};
auto S2Request(const SnapshotChunk &chunk, uint64_t request) -> InstallSnapshotRequest {
  return {3, 2, request, chunk.snapshot_id_, chunk.last_included_index_, chunk.last_included_term_,
          chunk.offset_, chunk.total_size_, chunk.payload_checksum_, chunk.done_, chunk.data_,
          chunk.delta_session_, chunk.reuse_};
}
}

TEST(FinalPerformanceTest, S2CloneAbandonedOnlyAfterDurableCreate) {
  for (const unsigned fault : {0U, 1U, 2U}) {
    SCOPED_TRACE(fault);
    RetirementFixture f;
    auto storage = OpenStorage(f);
    const ObjectPageOptions options{256, {f.config.deployment_.space_, 5}};
    auto pages = ObjectPageStorage::Create(storage, options);
    pages->EnsurePages(1);
    auto capture = std::make_optional(pages->Capture(1, std::nullopt));
    std::atomic<bool> cancelled{false};
    unsigned barriers = 0;
    // Identity and descriptor barriers complete before EnsurePages checks cancellation.
    S2SyncObserver observer([&] {
      if (fault == 0 && ++barriers == 2) cancelled.store(true);
      return false;
    });
    auto retirer = std::make_shared<WorkspaceRetirer>(storage, options);
    uint64_t abandoned = 0;
    a5_sync_countdown.store(fault);
    EXPECT_THROW(ObjectPageStorage::Clone(storage, std::move(*capture), &cancelled, [&](uint64_t space) {
      abandoned = space;
      retirer->Enqueue(space);
    }), std::exception);
    a5_sync_countdown.store(0);
    if (fault == 0) {
      ASSERT_NE(abandoned, 0U);
      EXPECT_EQ(retirer->PendingCount(), 1U);
      EXPECT_TRUE(storage->Objects().Control(options.registry_, abandoned));
      capture.reset();
      ASSERT_TRUE(AwaitRetirement([&] { retirer->Collect(8); return retirer->PendingCount() == 0; }));
      S1ExpectWorkspaceRemoved(*storage, abandoned, options, 1);
    } else {
      // Identity or descriptor Create is uncertain: no reclaim authorization.
      EXPECT_EQ(abandoned, 0U);
      EXPECT_EQ(retirer->PendingCount(), 0U);
    }
    storage->Close();
  }
}

TEST(FinalPerformanceTest, S2CheckpointAbandonmentAndUncertainOrDurableAuthority) {
  for (const unsigned mode : {0U, 1U, 2U}) {
    SCOPED_TRACE(mode);  // Cancel before root; uncertain root; export failure after durable root.
    RetirementFixture f;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    auto files = std::make_shared<PosixDurableStorage>();
    auto directory = NodeDirectory::Open(f.root / "business", files);
    const ObjectPageOptions options{256, {space, 5}};
    auto machine = BusTubRaftStateMachine::OpenObjectPages(
        directory.get(), files, 64, {storage, options, f.config.deployment_.pages_->cache_});
    ApplySql(*machine, 1, "CREATE TABLE t(id int PRIMARY KEY);");
    const auto before = storage->Objects().Controls(options.registry_, 1, 100);
    auto writer = machine->CaptureSharedSnapshot(*storage, 1, 3);
    const auto destination = RaftObjectStorageTestPeer::Candidate(*objects);
    std::atomic<bool> fired{false};
    {
      S2SyncObserver observer([&] {
        const auto phase = machine->RaftSnapshotProgress().phase_;
        if ((mode == 0 && phase == SnapshotPhase::Seal) ||
            (mode == 1 && phase == SnapshotPhase::CheckpointPublish)) {
          if (!fired.exchange(true)) {
            if (mode == 0) machine->SetSnapshotDraining(true);
            return mode == 1;
          }
        }
        return false;
      });
      EXPECT_THROW(writer(*storage, {space, destination}, mode == 2 ? 1 : 1024 * 1024), std::exception);
    }
    writer = {};
    auto retirer = machine->RetiredWorkspaces();
    if (mode != 2) EXPECT_TRUE(fired);
    uint64_t candidate = 0;
    if (mode != 1) {
      const auto after = storage->Objects().Controls(options.registry_, 1, 100);
      for (const auto &entry : after) {
        if (std::none_of(before.begin(), before.end(), [&](const auto &old) { return old.item_ == entry.item_; }))
          candidate = entry.item_;
      }
      ASSERT_NE(candidate, 0U);
    }
    if (mode == 0) {
      EXPECT_EQ(retirer->PendingCount(), 1U);
      machine->SetSnapshotDraining(false);
      ASSERT_TRUE(AwaitRetirement([&] { retirer->Collect(8); return retirer->PendingCount() == 0; }));
      S1ExpectWorkspaceRemoved(*storage, candidate, options, 1);
      EXPECT_FALSE(storage->Objects().Control(options.registry_, 0));
    } else {
      EXPECT_EQ(retirer->PendingCount(), 0U);
      if (mode == 2) {
        const auto root = storage->Objects().Control(options.registry_, 0);
        ASSERT_TRUE(root);
        EXPECT_EQ(ByteReader(*root).ReadU64(), candidate);
        EXPECT_EQ(machine->PollCheckpoint(), 1U);
      }
    }
    machine.reset();
    objects.reset();
    storage->Close();
    if (mode == 1) {
      storage->Open();
      const auto root = storage->Objects().Control(options.registry_, 0);
      ASSERT_TRUE(root);  // The test-local fdatasync performed the real barrier.
      candidate = ByteReader(*root).ReadU64();
      EXPECT_TRUE(std::none_of(before.begin(), before.end(), [&](const auto &old) { return old.item_ == candidate; }));
      EXPECT_TRUE(storage->Objects().Control(options.registry_, candidate));
      EXPECT_GT(storage->Objects().Describe({candidate, 0}).size_, 0U);
      storage->Close();
    }
  }
}

TEST(FinalPerformanceTest, S2ReceiveProtocolNacksButStorageErrorsKeepSessionAndFailStop) {
  for (unsigned mode : {0U, 1U, 2U, 3U, 4U}) {
    SCOPED_TRACE(mode);  // checksum, conflicting duplicate, rejected IO size, indeterminate Journal.
    RetirementFixture f;
    const auto unit = f.config.deployment_.storage_.objects_->allocator_.allocation_bytes_;
    f.config.deployment_.storage_.objects_->max_write_bytes_ = unit;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    RaftObjectStorageTestPeer::Chunk(*objects, unit);
    auto stable = StableStore::OpenObjects(objects);
    stable->Update(3, std::nullopt, 0);
    auto transport = std::make_shared<InMemoryRaftTransport>();
    auto machine = std::make_shared<KvStateMachine>();
    SynchronousTestNode node(RaftNodeConfig{1, {1, 2, 3}, 600000, 900000, 50, "S2-errors"}, transport,
                             std::move(stable), LogStore::OpenObjects(objects, 0, 0, 0), machine,
                             SnapshotStore::OpenObjects(objects));
    auto &snapshots = RaftNodeTestPeer::Snapshots(node);
    const auto body = RaftObjectStorageTestPeer::NextObject(*objects);
    std::vector<std::byte> bytes(2 * unit + 1, std::byte{7});
    SnapshotChunk chunk{"incoming", 1, 3, 0, bytes.size(), Crc32c(bytes), false, {bytes.begin(), bytes.begin() + unit}};
    node.Receive(2, S2Request(chunk, 1));
    ASSERT_TRUE(SnapshotStoreTestPeer::Receiving(snapshots));
    transport->Clear();
    chunk.offset_ = unit;
    chunk.data_.assign(bytes.begin() + unit, bytes.end());
    chunk.done_ = true;
    if (mode == 0) chunk.data_.back() = std::byte{8};
    if (mode == 1) {
      chunk.offset_ = 0;
      chunk.data_ = {std::byte{8}};
      chunk.done_ = false;
    }
    if (mode == 2) RaftObjectStorageTestPeer::Chunk(*objects, 2 * unit);
    if (mode == 4) objects->EnterDraining();  // Cancellation without Raft drain is a fault.
    if (mode == 3) a5_sync_countdown.store(2);  // Append data barrier, then Journal barrier.
    if (mode < 2) {
      EXPECT_NO_THROW(node.Receive(2, S2Request(chunk, 2)));
      EXPECT_FALSE(SnapshotStoreTestPeer::Receiving(snapshots));
      EXPECT_NE(node.Role(), RaftRole::STOPPED);
      const auto replies = transport->TakeAll();
      ASSERT_EQ(replies.size(), 1U);
      ASSERT_TRUE(std::holds_alternative<InstallSnapshotResponse>(replies.front().message_));
      EXPECT_FALSE(std::get<InstallSnapshotResponse>(replies.front().message_).success_);
      EXPECT_EQ(CollectRemoved(*objects, 1), 1U);
      ExpectRemoved(*storage, space, body);
      // A fresh valid image can still install on the same protocol instance.
      KvStateMachine retry_source;
      retry_source.Apply({1, 1, 3, EntryType::NOOP, {}});
      const auto valid = retry_source.CreateSnapshot();
      SnapshotChunk retry{"retry", 1, 3, 0, valid.size(), Crc32c(valid), true, valid};
      EXPECT_NO_THROW(node.Receive(2, S2Request(retry, 3)));
      EXPECT_EQ(node.PublishedAppliedIndex(), 1U);
    } else {
      if (mode == 2) EXPECT_THROW(node.Receive(2, S2Request(chunk, 2)), MetadataError);
      else if (mode == 3) EXPECT_THROW(node.Receive(2, S2Request(chunk, 2)), std::system_error);
      else EXPECT_THROW(node.Receive(2, S2Request(chunk, 2)), ObjectRetryCancelled);
      a5_sync_countdown.store(0);
      EXPECT_EQ(node.Role(), RaftRole::STOPPED);
      // This checks CancelStaged itself was never called, even if lower layers fence retirement.
      EXPECT_TRUE(SnapshotStoreTestPeer::Receiving(snapshots));
      EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 0U);
      EXPECT_TRUE(transport->TakeAll().empty());
    }
    storage->Close();
  }
}

TEST(FinalPerformanceTest, S2FullSnapshotReceiveQuotaFullNacksWithoutFailStopAndRetriesAfterCollect) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 1;
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  auto &receiver = DistributedNodeTestPeer::Snapshots(*node);
  auto transport = std::make_shared<InMemoryRaftTransport>();
  DistributedNodeTestPeer::Transport(*node, transport);

  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "source", files);
  const auto created = storage->CreateObjectSpace(storage->Objects());
  Durable(created.result_);
  const ObjectPageDeployment deployment{storage, {256, {*created.space_, 5}}, f.config.deployment_.pages_->cache_};
  auto source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
  ApplySql(*source, 1, "CREATE TABLE t(id int PRIMARY KEY, v int);");
  ApplySql(*source, 2, "INSERT INTO t VALUES (1, 10);");
  std::vector<std::byte> bytes;
  source->WriteSnapshot([&](const auto &part) { bytes.insert(bytes.end(), part.begin(), part.end()); });
  ASSERT_GT(bytes.size(), 1U);
  const auto middle = bytes.size() / 2;
  SnapshotChunk chunk{"quota-full", 2, 3, 0, bytes.size(), Crc32c(bytes), false,
                      {bytes.begin(), bytes.begin() + middle}};

  node->Start();
  storage->SetStoreMaintenance({});  // Keep quota full until the explicit Collect below.
  const auto retired = RaftObjectStorageTestPeer::Candidate(*objects);
  RaftObjectStorageTestPeer::Retire(*objects, retired);
  ASSERT_EQ(RaftObjectStorageTestPeer::Owned(*objects), f.config.deployment_.raft_.max_owned_objects_);
  ASSERT_FALSE(objects->HasCandidateBudget());
  const auto next_object = RaftObjectStorageTestPeer::NextObject(*objects);
  auto send = [&](const SnapshotChunk &part, uint64_t request) {
    DistributedNodeTestPeer::Receive(*node, S2Request(part, request));
    ASSERT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::Idle(*node); }));
  };
  auto healthy = [&] {
    EXPECT_TRUE(node->IsRunning());
    EXPECT_FALSE(DistributedNodeTestPeer::ProtocolStopped(*node));
    EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
    EXPECT_FALSE(RaftObjectStorageTestPeer::RecordedError(*objects));
    EXPECT_FALSE(storage->State().error_);
    EXPECT_FALSE(storage->State().object_error_);
    EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).status_, ClientResponseStatus::OK);
  };
  auto response = [&](uint64_t request, bool success, bool complete, uint64_t match, uint64_t next) {
    const auto replies = transport->TakeAll();
    ASSERT_EQ(replies.size(), 1U);
    EXPECT_EQ(replies.front().to_, 2U);
    ASSERT_TRUE(std::holds_alternative<InstallSnapshotResponse>(replies.front().message_));
    const auto &reply = std::get<InstallSnapshotResponse>(replies.front().message_);
    EXPECT_EQ(reply.term_, 3U);
    EXPECT_EQ(reply.request_id_, request);
    EXPECT_EQ(reply.success_, success);
    EXPECT_FALSE(reply.stale_);
    EXPECT_EQ(reply.complete_, complete);
    EXPECT_EQ(reply.match_index_, match);
    EXPECT_EQ(reply.next_offset_, next);
  };
  send(chunk, 1);
  response(1, false, false, 0, 0);
  healthy();
  EXPECT_FALSE(DistributedNodeTestPeer::IncomingDelta(*node));
  EXPECT_FALSE(SnapshotStoreTestPeer::Receiving(receiver));
  EXPECT_EQ(RaftObjectStorageTestPeer::NextObject(*objects), next_object);
  EXPECT_EQ(RaftObjectStorageTestPeer::Owned(*objects), f.config.deployment_.raft_.max_owned_objects_);
  EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 0U);

  ASSERT_EQ(CollectRemoved(*objects, 1), 1U);
  ExpectRemoved(*storage, f.config.deployment_.space_, retired);
  ASSERT_TRUE(objects->HasCandidateBudget());
  send(chunk, 2);
  response(2, true, false, 0, middle);
  ASSERT_TRUE(SnapshotStoreTestPeer::Receiving(receiver));
  chunk.offset_ = middle;
  chunk.data_.assign(bytes.begin() + middle, bytes.end());
  chunk.done_ = true;
  send(chunk, 3);
  response(3, true, true, 2, 0);
  healthy();
  EXPECT_FALSE(SnapshotStoreTestPeer::Receiving(receiver));
  EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 2U);
  ASSERT_TRUE(receiver.Latest());
  EXPECT_EQ(receiver.Latest()->snapshot_id_, chunk.snapshot_id_);
  EXPECT_EQ(receiver.Input(*receiver.Latest()).Read(0, bytes.size()), bytes);
  const auto read = node->HandleRequest(ClientReadRequestV1{2, ClientReadConsistency::STALE, "SELECT v FROM t;"});
  ASSERT_EQ(read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(read.payload_).rows_, (std::vector<std::vector<std::string>>{{"10"}}));
  node->Stop();
}

TEST(FinalPerformanceTest, S2FinishDeltaStopStartUnderRealPressureRestartsAndReclaimsBothObjects) {
  for (const bool share : {false, true}) {
    SCOPED_TRACE(share ? "Share" : "Resize");
    RetirementFixture f;
    f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
    f.config.deployment_.storage_.transactions_->max_requests_ = 1;
    f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
    {
      auto storage = OpenStorage(f);
      RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
      storage->Close();
    }
    auto node = DistributedNode::Open(RetirementNodeConfig(f));
    auto storage = DistributedNodeTestPeer::Storage(*node);
    auto objects = DistributedNodeTestPeer::Objects(*node);
    auto &receiver = DistributedNodeTestPeer::Snapshots(*node);
    const auto space = f.config.deployment_.space_;
    const auto created = storage->CreateObjectSpace(storage->Objects());
    Durable(created.result_);
    auto sender_objects = RaftObjectStorage::Create(storage, *created.space_, f.config.deployment_.raft_);
    auto sender = SnapshotStore::OpenObjects(sender_objects);
    auto files = std::make_shared<PosixDurableStorage>();
    auto directory = NodeDirectory::Open(f.root / "source", files);
    const ObjectPageDeployment deployment{storage, {256, {*created.space_, 5}}, f.config.deployment_.pages_->cache_};
    auto source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
    ApplySql(*source, 1, "CREATE TABLE t(id int PRIMARY KEY, v varchar(512));");
    std::string sql = "INSERT INTO t VALUES ";
    for (int i = 1; i <= 64; ++i) {
      if (i != 1) sql += ",";
      sql += "(" + std::to_string(i) + ",'" + std::string(480, 'q') + "')";
    }
    ApplySql(*source, 2, sql + ";");
    ASSERT_TRUE(source->RequestCheckpoint(2, 3));
    source->DrainCheckpoint();
    source.reset();
    source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
    const auto base = sender->Capture(2, 3, *source);
    ApplySql(*source, 3, "UPDATE t SET v = 'changed' WHERE id = 1;");
    const auto target = sender->Capture(3, 3, *source);
    const auto offer = sender->OfferDelta(target);
    ASSERT_TRUE(offer);
    const auto plan = offer->plan_();
    ASSERT_TRUE(plan);
    node->Start();
    storage->SetStoreMaintenance({});
    uint64_t request = 1;
    auto send = [&](const RaftMessage &message) {
      DistributedNodeTestPeer::Receive(*node, message);
      EXPECT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::Idle(*node); }));
      EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
    };
    const auto base_input = sender->Input(base);
    for (uint64_t offset = 0; offset < base.payload_size_;) {
      const auto size = std::min<uint64_t>(64 * 1024, base.payload_size_ - offset);
      send(S2Request({base.snapshot_id_, 2, 3, offset, base.payload_size_, base.payload_checksum_,
                      offset + size == base.payload_size_, base_input.Read(offset, size)}, request++));
      offset += size;
    }
    ASSERT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 2U);
    const auto session = ++request;
    send(SnapshotOfferRequest{3, 2, session, target, base});
    ASSERT_TRUE(DistributedNodeTestPeer::IncomingDelta(*node));
    SnapshotChunk final;
    for (uint64_t offset = 0; offset < target.payload_size_;) {
      auto chunk = plan->chunk_(offset, BUSTUB_PAGE_SIZE);
      chunk.delta_session_ = session;
      if (chunk.done_) { final = chunk; break; }
      send(S2Request(chunk, ++request));
      offset += chunk.reuse_ ? chunk.reuse_->length_ : chunk.data_.size();
    }
    ASSERT_TRUE(final.reuse_);  // Final request enters FinishDelta without a scratch Append first.
    const auto body = SnapshotStoreTestPeer::Body(receiver);
    const auto scratch = SnapshotStoreTestPeer::Scratch(receiver);
    RetirementPressure pressure(storage);
    pressure.Saturate();
    DistributedNodeTestPeer::Receive(*node, S2Request(final, ++request));
    auto resized_body = [&] {
      try {
        return storage->Objects().Describe({space, body}).size_ == target.payload_size_;
      } catch (const MetadataCommitBusy &) {
        return false;
      }
    };
    const bool waiting = AwaitRetirement([&] {
      return RaftObjectStorageTestPeer::InFlightTryCommits(*objects) > 0 || resized_body();
    });
    EXPECT_TRUE(waiting);  // Accepted Resize (planning/admission), or durable Resize followed by Share pressure.
    if (share) {
      // Release only enough pinned versions for Resize; keep the pre-Resize root
      // pinned. The following Share needs fresh metadata and remains under pressure.
      bool resized = resized_body();
      while (!resized && pressure.ReleaseOneOldVersion()) {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(30);
        do {
          resized = resized_body();
          if (resized) break;
          std::this_thread::yield();
        } while (std::chrono::steady_clock::now() < deadline);
        if (resized) break;
      }
      EXPECT_TRUE(resized);
      EXPECT_TRUE(AwaitRetirement([&] { return RaftObjectStorageTestPeer::InFlightTryCommits(*objects) == 0; }));
      EXPECT_FALSE(DistributedNodeTestPeer::Idle(*node));
      EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
    }
    auto stop = std::async(std::launch::async, [&] { node->Stop(); });
    const auto stopped = stop.wait_for(std::chrono::seconds(2));
    EXPECT_EQ(stopped, std::future_status::ready);
    if (stopped != std::future_status::ready) pressure.Release();
    stop.get();
    EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
    EXPECT_FALSE(SnapshotStoreTestPeer::HalfComplete(receiver));
    EXPECT_FALSE(SnapshotStoreTestPeer::Receiving(receiver));
    EXPECT_FALSE(DistributedNodeTestPeer::IncomingDelta(*node));
    EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), 2U);
    pressure.Release();
    node->Start();  // Same DistributedNode, RaftNode, SnapshotStore and object context.
    ASSERT_TRUE(AwaitRetirement([&] {
      return !storage->Objects().Control({space, 4}, body) && !storage->Objects().Control({space, 4}, scratch);
    }));
    ExpectRemoved(*storage, space, body);
    ExpectRemoved(*storage, space, scratch);
    send(SnapshotOfferRequest{3, 2, ++request, target, base});
    const auto retry_session = request;
    ASSERT_TRUE(DistributedNodeTestPeer::IncomingDelta(*node));
    for (uint64_t offset = 0; offset < target.payload_size_;) {
      auto chunk = plan->chunk_(offset, BUSTUB_PAGE_SIZE);
      chunk.delta_session_ = retry_session;
      send(S2Request(chunk, ++request));
      offset += chunk.reuse_ ? chunk.reuse_->length_ : chunk.data_.size();
    }
    EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 3U);
    EXPECT_EQ(receiver.Latest()->snapshot_id_, target.snapshot_id_);
    EXPECT_EQ(receiver.Input(*receiver.Latest()).Read(0, target.payload_size_),
              sender->Input(target).Read(0, target.payload_size_));
    EXPECT_EQ(ClientQueryResultCodec::Decode(DistributedNodeTestPeer::StateMachine(*node)
                  .ExecuteReadSql("SELECT v FROM t WHERE id = 1;", 3).payload_).rows_,
              (std::vector<std::vector<std::string>>{{"changed"}}));
    node->Stop();
    source.reset();
  }
}
namespace {
auto S2NativeBytes(uint64_t index) -> std::vector<std::byte> {
  ByteWriter out;
  out.PutBytes(PAGE_SNAPSHOT_MAGIC.data(), PAGE_SNAPSHOT_MAGIC.size());
  out.PutU32(1);
  out.PutU32(BUSTUB_PAGE_SIZE);
  out.PutU64(index);
  out.PutU64(1);
  out.PutU64(1);
  out.PutU64(0);
  out.PutU64(0);
  out.PutU32(0);
  auto bytes = out.Take();
  bytes.resize(2 * BUSTUB_PAGE_SIZE, std::byte{0});
  return bytes;
}
}

TEST(FinalPerformanceTest, S2FullAndScratchAppendWaitsCancelOnDrain) {
  for (const bool delta : {false, true}) {
    SCOPED_TRACE(delta);
    RetirementFixture f;
    f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    auto store = SnapshotStore::OpenObjects(objects);
    const auto bytes = S2NativeBytes(1);
    store->StageChunk({"base", 1, 3, 0, bytes.size(), Crc32c(bytes), true, bytes});
    const auto base = store->PublishStaged("base", true);
    const auto target_bytes = S2NativeBytes(2);
    RaftSnapshot target{1, 2, "target", 2, 3, target_bytes.size(), Crc32c(target_bytes)};
    if (delta) ASSERT_TRUE(store->BeginDelta(target, base, 1));
    else store->StageChunk({"target", 2, 3, 0, target_bytes.size(), Crc32c(target_bytes), false, {target_bytes[0]}});
    const auto body = SnapshotStoreTestPeer::Body(*store);
    const auto scratch = delta ? SnapshotStoreTestPeer::Scratch(*store) : 0;
    RetirementPressure pressure(storage);
    pressure.Saturate();
    SnapshotChunk chunk{"target", 2, 3, delta ? 0U : 1U, target_bytes.size(), Crc32c(target_bytes), false,
                        {target_bytes.begin() + (delta ? 0 : 1), target_bytes.begin() + BUSTUB_PAGE_SIZE}};
    if (delta) chunk.delta_session_ = 1;
    auto receive = std::async(std::launch::async, [&] { return store->StageChunk(chunk); });
    EXPECT_TRUE(AwaitRetirement([&] { return RaftObjectStorageTestPeer::InFlightMetadataWaits(*objects) != 0; }));
    objects->EnterDraining();
    const auto stopped = receive.wait_for(std::chrono::seconds(2));
    EXPECT_EQ(stopped, std::future_status::ready);
    if (stopped != std::future_status::ready) pressure.Release();
    EXPECT_THROW(receive.get(), ObjectRetryCancelled);
    store->CancelStaged("target");
    EXPECT_FALSE(SnapshotStoreTestPeer::Receiving(*store));
    EXPECT_EQ(RaftObjectStorageTestPeer::DeferredCount(*objects), delta ? 2U : 1U);
    // The projected flag remains set until the last nested drain owner leaves.
    objects->EnterDraining();
    objects->LeaveDraining();
    EXPECT_TRUE(objects->DrainingFlag()->load());
    pressure.Release();
    objects->LeaveDraining();
    EXPECT_FALSE(objects->DrainingFlag()->load());
    EXPECT_EQ(CollectRemoved(*objects, delta ? 2 : 1), delta ? 2U : 1U);
    ExpectRemoved(*storage, space, body);
    if (delta) ExpectRemoved(*storage, space, scratch);
    EXPECT_EQ(store->Input(base).Read(0, bytes.size()), bytes);
    storage->Close();
  }
}

TEST(FinalPerformanceTest, S2DeltaValidationFailureInvalidatesBeforeDuplicateRetry) {
  for (const bool bad_format : {false, true}) {
    RetirementFixture f;
    auto storage = OpenStorage(f);
    const auto space = f.config.deployment_.space_;
    auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
    auto store = SnapshotStore::OpenObjects(objects);
    const auto bytes = S2NativeBytes(1);
    store->StageChunk({"base", 1, 3, 0, bytes.size(), Crc32c(bytes), true, bytes});
    const auto base = store->PublishStaged("base", true);
    auto target_bytes = S2NativeBytes(2);
    if (bad_format) target_bytes[11] = std::byte{2};  // Unsupported native format, but valid outer checksum.
    const uint32_t checksum = Crc32c(target_bytes) ^ (bad_format ? 0 : 1);
    const RaftSnapshot target{1, 2, "target", 2, 3, target_bytes.size(), checksum};
    ASSERT_TRUE(store->BeginDelta(target, base, 1));
    const auto body = SnapshotStoreTestPeer::Body(*store), scratch = SnapshotStoreTestPeer::Scratch(*store);
    SnapshotChunk chunk{"target", 2, 3, 0, target_bytes.size(), checksum, true, target_bytes, 1};
    EXPECT_THROW(store->StageChunk(chunk), SnapshotProtocolError);
    EXPECT_TRUE(SnapshotStoreTestPeer::Invalidated(*store));
    EXPECT_FALSE(SnapshotStoreTestPeer::HalfComplete(*store));
    EXPECT_THROW(store->StageChunk(chunk), SnapshotProtocolError);
    store->CancelStaged("target");
    EXPECT_EQ(CollectRemoved(*objects, 2), 2U);
    ExpectRemoved(*storage, space, body);
    ExpectRemoved(*storage, space, scratch);
    storage->Close();
  }
}

TEST(FinalPerformanceTest, B2SnapshotOfferQuotaBusyKeepsFloorAndRecoversOnSameRequestId) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 8;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(2);
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  auto objects = DistributedNodeTestPeer::Objects(*node);
  const auto space = f.config.deployment_.space_;
  const auto created = storage->CreateObjectSpace(storage->Objects());
  Durable(created.result_);
  auto sender_objects = RaftObjectStorage::Create(storage, *created.space_, f.config.deployment_.raft_);
  auto sender = SnapshotStore::OpenObjects(sender_objects);
  auto files = std::make_shared<PosixDurableStorage>();
  auto directory = NodeDirectory::Open(f.root / "source", files);
  const ObjectPageDeployment deployment{storage, {256, {*created.space_, 5}}, f.config.deployment_.pages_->cache_};
  auto source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
  ApplySql(*source, 1, "CREATE TABLE t(id int PRIMARY KEY, v varchar(512));");
  std::string sql = "INSERT INTO t VALUES ";
  for (int i = 1; i <= 64; ++i) {
    if (i != 1) sql += ",";
    sql += "(" + std::to_string(i) + ",'" + std::string(480, 'q') + "')";
  }
  ApplySql(*source, 2, sql + ";");
  ASSERT_TRUE(source->RequestCheckpoint(2, 3));
  source->DrainCheckpoint();
  source.reset();
  source = BusTubRaftStateMachine::OpenObjectPages(directory.get(), files, 64, deployment);
  const auto base = sender->Capture(2, 3, *source);
  ApplySql(*source, 3, "UPDATE t SET v = 'next' WHERE id = 1;");
  const auto target = sender->Capture(3, 3, *source);
  const auto offer = sender->OfferDelta(target);
  ASSERT_TRUE(offer);
  const auto plan = offer->plan_();
  ASSERT_TRUE(plan);

  node->Start();
  storage->SetStoreMaintenance({});
  uint64_t request = 1;
  auto send = [&](const RaftMessage &message) {
    DistributedNodeTestPeer::Receive(*node, message);
    EXPECT_TRUE(AwaitRetirement([&] { return DistributedNodeTestPeer::Idle(*node); }));
    EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  };
  const auto base_input = sender->Input(base);
  for (uint64_t offset = 0; offset < base.payload_size_;) {
    const auto size = std::min<uint64_t>(64 * 1024, base.payload_size_ - offset);
    send(S2Request({base.snapshot_id_, 2, 3, offset, base.payload_size_, base.payload_checksum_,
                    offset + size == base.payload_size_, base_input.Read(offset, size)},
                   request++));
    offset += size;
  }
  ASSERT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 2U);

  // Fill receiver Raft object ownership quota before sending SnapshotOfferRequest.
  std::vector<uint64_t> fillers;
  while (true) {
    try {
      fillers.push_back(RaftObjectStorageTestPeer::Candidate(*objects));
    } catch (const ObjectOwnershipQuotaBusy &) {
      break;
    }
  }
  ASSERT_FALSE(fillers.empty());

  const auto session = ++request;
  send(SnapshotOfferRequest{3, 2, session, target, base});
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  EXPECT_FALSE(DistributedNodeTestPeer::IncomingDelta(*node));

  // Release filler objects and retry with the EXACT SAME request_id: floor must not have advanced.
  for (const auto object : fillers) {
    RaftObjectStorageTestPeer::Retire(*objects, object);
  }
  ASSERT_EQ(CollectRemoved(*objects, fillers.size()), fillers.size());

  send(SnapshotOfferRequest{3, 2, session, target, base});
  EXPECT_TRUE(DistributedNodeTestPeer::IncomingDelta(*node));
  for (uint64_t offset = 0; offset < target.payload_size_;) {
    auto chunk = plan->chunk_(offset, BUSTUB_PAGE_SIZE);
    chunk.delta_session_ = session;
    send(S2Request(chunk, ++request));
    offset += chunk.reuse_ ? chunk.reuse_->length_ : chunk.data_.size();
  }
  EXPECT_EQ(node->HandleRequest(ClientStatusRequestV1{1}).published_applied_index_, 3U);
  node->Stop();
  source.reset();
}

TEST(FinalPerformanceTest, B4FollowerAppendEntriesQuotaBusyPreservesTermAndRecovers) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 6;
  f.config.deployment_.raft_.segment_bytes_ = 4096;
  f.config.deployment_.raft_.io_chunk_bytes_ = 4096;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  auto log = LogStore::OpenObjects(objects, 0, 0, 0);
  auto stable = StableStore::OpenObjects(objects);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  auto machine = std::make_shared<KvStateMachine>();
  auto transport = std::make_shared<InMemoryRaftTransport>();
  SynchronousTestNode node(RaftNodeConfig{1, {1, 2, 3}, 100, 300, 50, "b4-follower"}, transport, std::move(stable),
                           std::move(log), machine, std::move(snapshots));

  // Exhaust Raft object ownership quota before the first log segment is allocated.
  std::vector<uint64_t> fillers;
  while (true) {
    try {
      fillers.push_back(RaftObjectStorageTestPeer::Candidate(*objects));
    } catch (const ObjectOwnershipQuotaBusy &) {
      break;
    }
  }
  ASSERT_FALSE(fillers.empty());

  // Higher-term AppendEntries: ObserveHigherTerm persists term=5, then Append hits pre-publish QuotaBusy.
  const ReplicatedLogEntry entry{1, 1, 5, EntryType::KV_COMMAND, KvCommandCodec::Encode({1, KvOperation::PUT, "k", "v"})};
  node.Receive(2, AppendEntriesRequest{5, 2, 10, 0, 0, {entry}, 0, std::nullopt});
  EXPECT_EQ(node.Role(), RaftRole::FOLLOWER);
  EXPECT_EQ(node.CurrentTerm(), 5U);  // Persisted hard_state must NEVER be rolled back!
  EXPECT_EQ(node.LastLogIndex(), 0U);
  auto replies = transport->TakeAll();
  ASSERT_EQ(replies.size(), 1U);
  ASSERT_TRUE(std::holds_alternative<AppendEntriesResponse>(replies[0].message_));
  const auto &resp = std::get<AppendEntriesResponse>(replies[0].message_);
  EXPECT_FALSE(resp.success_);
  EXPECT_EQ(resp.term_, 5U);
  EXPECT_EQ(resp.conflict_index_, 0U);
  EXPECT_FALSE(resp.conflict_term_.has_value());

  // Free fillers via normal Retire + Collect (proves GC/reclaim does not self-deadlock on Candidate quota).
  for (const auto object : fillers) {
    RaftObjectStorageTestPeer::Retire(*objects, object);
  }
  ASSERT_EQ(CollectRemoved(*objects, fillers.size()), fillers.size());

  // Retry the same AppendEntries -> succeeds cleanly.
  node.Receive(2, AppendEntriesRequest{5, 2, 11, 0, 0, {entry}, 1, std::nullopt});
  EXPECT_EQ(node.Role(), RaftRole::FOLLOWER);
  EXPECT_EQ(node.LastLogIndex(), 1U);
  EXPECT_EQ(node.PublishedAppliedIndex(), 1U);
  EXPECT_EQ(machine->Get("k"), std::optional<std::string>{"v"});
  node.Drain();
  storage->Close();
}

TEST(FinalPerformanceTest, B4LeaderNoopAndProposalQuotaBusyBackOffWithoutFailStop) {
  RetirementFixture f;
  f.config.deployment_.raft_.max_owned_objects_ = 6;
  f.config.deployment_.raft_.segment_bytes_ = 4096;
  f.config.deployment_.raft_.io_chunk_bytes_ = 4096;
  auto storage = OpenStorage(f);
  const auto space = f.config.deployment_.space_;
  auto objects = RaftObjectStorage::Create(storage, space, f.config.deployment_.raft_);
  auto log = LogStore::OpenObjects(objects, 0, 0, 0);
  auto stable = StableStore::OpenObjects(objects);
  auto snapshots = SnapshotStore::OpenObjects(objects);
  auto machine = std::make_shared<KvStateMachine>();
  auto transport = std::make_shared<InMemoryRaftTransport>();
  RaftNodeConfig cfg{1, {1, 2, 3}, 100, 300, 50, "b4-leader", [](uint64_t min, uint64_t) { return min; }};
  SynchronousTestNode node(std::move(cfg), transport, std::move(stable), std::move(log), machine, std::move(snapshots));

  // Part A: BecomeLeader NOOP hitting pre-commit ObjectOwnershipQuotaBusy steps down cleanly to FOLLOWER.
  std::vector<uint64_t> fillers;
  while (true) {
    try {
      fillers.push_back(RaftObjectStorageTestPeer::Candidate(*objects));
    } catch (const ObjectOwnershipQuotaBusy &) {
      break;
    }
  }
  ASSERT_FALSE(fillers.empty());

  node.Tick(100);  // Starts election term 1.
  transport->Clear();
  node.Receive(2, RequestVoteResponse{1, true});
  EXPECT_EQ(node.Role(), RaftRole::FOLLOWER);  // Stepped down cleanly instead of STOPPED!
  EXPECT_EQ(node.CurrentTerm(), 1U);
  EXPECT_EQ(node.LastLogIndex(), 0U);

  // Release 1 filler so NOOP can allocate a log segment, then elect in term 2.
  RaftObjectStorageTestPeer::Retire(*objects, fillers.back());
  fillers.pop_back();
  ASSERT_EQ(CollectRemoved(*objects, 1), 1U);

  node.Tick(300);  // Election term 2.
  transport->Clear();
  node.Receive(2, RequestVoteResponse{2, true});
  ASSERT_EQ(node.Role(), RaftRole::LEADER);
  ASSERT_EQ(node.LastLogIndex(), 1U);
  // Commit NOOP so LeaderReady() becomes true.
  uint64_t noop_req = 0;
  for (const auto &env : transport->TakeAll()) {
    if (env.to_ == 2 && std::holds_alternative<AppendEntriesRequest>(env.message_)) {
      noop_req = std::get<AppendEntriesRequest>(env.message_).request_id_;
    }
  }
  ASSERT_GT(noop_req, 0U);
  node.Receive(2, AppendEntriesResponse{2, noop_req, true, 1, std::nullopt, 0, std::nullopt});
  ASSERT_TRUE(node.LeaderReady());
  transport->Clear();

  // Part B: Fill remaining quota; propose an entry large enough (>4096B segment) to require a new log segment.
  while (true) {
    try {
      fillers.push_back(RaftObjectStorageTestPeer::Candidate(*objects));
    } catch (const ObjectOwnershipQuotaBusy &) {
      break;
    }
  }
  auto make_big = [] {
    return std::vector<ReplicatedLogEntry>{
        {1, 0, 0, EntryType::KV_COMMAND, KvCommandCodec::Encode({1, KvOperation::PUT, "big", std::string(5000, 'z')})}};
  };
  auto big = make_big();
  const auto attempt = node.ProposeBatch(big);
  ASSERT_TRUE(attempt);
  node.AwaitIdle();
  EXPECT_EQ(node.Role(), RaftRole::LEADER);  // No FailStop!
  EXPECT_EQ(node.LastLogIndex(), 1U);        // Unpublished!
  const auto res = node.TakeProposalResult(attempt->attempt_id_, 0);
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status_, ProposalEntryStatus::Unavailable);
  EXPECT_FALSE(res->error_);

  // Free fillers and retry -> commits cleanly.
  for (const auto object : fillers) {
    RaftObjectStorageTestPeer::Retire(*objects, object);
  }
  ASSERT_EQ(CollectRemoved(*objects, fillers.size()), fillers.size());

  auto big_retry = make_big();
  const auto retry = node.ProposeBatch(big_retry);
  ASSERT_TRUE(retry);
  node.AwaitIdle();
  EXPECT_EQ(node.LastLogIndex(), 2U);
  node.Drain();
  storage->Close();
}

TEST(FinalPerformanceTest, C1AndC2GarbageLoopTransientSpaceBacksOffWithoutLatchingAndRealFaultLatches) {
  RetirementFixture f;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(15);
  auto storage = OpenStorage(f);

  std::atomic<int> calls{0};
  std::atomic<bool> throw_real_fault{false};
  storage->SetStoreMaintenance([&] {
    const int n = calls.fetch_add(1);
    if (throw_real_fault.load()) {
      throw std::runtime_error("simulated real store maintenance fault");
    }
    if (n < 3) {
      throw MetadataError(MetadataErrorCode::ResourceUnavailable, "transient space pressure", true);
    }
  });

  ASSERT_TRUE(AwaitRetirement([&] { return calls.load() >= 4; }));
  const auto healthy = storage->State();
  EXPECT_FALSE(healthy.error_);
  EXPECT_FALSE(healthy.object_error_);

  // Now inject a genuine non-transient maintenance fault -> must latch into NodeStorage::State().
  throw_real_fault.store(true);
  ASSERT_TRUE(AwaitRetirement([&] {
    const auto st = storage->State();
    return st.error_ != nullptr || st.object_error_ != nullptr;
  }));
  storage->SetStoreMaintenance({});
  storage->Close();
}

TEST(FinalPerformanceTest, C4WorkspaceRetirerRoundRobinAndStatusExposesPendingCount) {
  RetirementFixture f;
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::milliseconds(5);
  {
    auto storage = OpenStorage(f);
    RaftObjectStorage::Create(storage, f.config.deployment_.space_, f.config.deployment_.raft_);
    storage->Close();
  }
  auto node = DistributedNode::Open(RetirementNodeConfig(f));
  auto storage = DistributedNodeTestPeer::Storage(*node);
  node->Start();
  storage->SetStoreMaintenance({});

  auto retirer = DistributedNodeTestPeer::StateMachine(*node).RetiredWorkspaces();
  ASSERT_NE(retirer, nullptr);

  // Create two fresh abandoned object spaces; enqueue both and verify round-robin Collect drains them cleanly.
  const auto s1 = storage->CreateObjectSpace(storage->Objects());
  Durable(s1.result_);
  const auto s2 = storage->CreateObjectSpace(storage->Objects());
  Durable(s2.result_);
  const ObjectKey reg{f.config.deployment_.space_, 5};
  for (uint64_t sp : {*s1.space_, *s2.space_}) {
    ObjectTransaction reg_tx{{}, {{reg, sp, std::vector<std::byte>{std::byte{1}}}}};
    auto sub = storage->SubmitObjects(reg_tx);
    ASSERT_TRUE(sub.ticket_);
    sub.ticket_->Wait();
    ASSERT_EQ(sub.ticket_->Result().outcome_, JournalOutcome::Durable);
    retirer->Enqueue(sp);
  }
  EXPECT_GE(retirer->PendingCount(), 2U);

  const auto status_resp = node->HandleRequest(ClientStatusRequestV1{1, true});
  ASSERT_EQ(status_resp.status_, ClientResponseStatus::OK);
  const std::string json(reinterpret_cast<const char *>(status_resp.payload_.data()), status_resp.payload_.size());
  EXPECT_NE(json.find("\"retired_workspaces_pending\":"), std::string::npos);

  retirer->Collect(32);
  EXPECT_EQ(retirer->PendingCount(), 0U);
  EXPECT_FALSE(retirer->Error());
  EXPECT_FALSE(DistributedNodeTestPeer::FatalError(*node));
  node->Stop();
}

TEST(FinalPerformanceTest, Commit1CaptureDoesNotPinMetadataUnderLowLivePageLimit) {
  DeviceFixture f;
  f.config.deployment_.storage_.metadata_.max_live_pages_ = 32;
  auto storage = OpenStorage(f);
  const ObjectPageOptions options{16, {f.config.deployment_.space_, 5}};
  auto pages = ObjectPageStorage::Create(storage, options);
  pages->EnsurePages(4);

  struct alignas(4096) AlignedPage {
    std::array<char, BUSTUB_PAGE_SIZE> data_{};
  };
  auto write_page = [&](ObjectPageStorage &target, page_id_t pid, char fill) {
    auto buf = std::make_shared<AlignedPage>();
    buf->data_.fill(fill);
    target.Write({PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf}});
  };
  auto read_page = [&](ObjectPageStorage &target, page_id_t pid) -> std::array<char, BUSTUB_PAGE_SIZE> {
    auto buf = std::make_shared<AlignedPage>();
    target.Read(PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf});
    return buf->data_;
  };

  for (page_id_t p = 0; p < 4; ++p) {
    write_page(*pages, p, static_cast<char>('A' + p));
  }
  auto capture = pages->Capture(4, std::nullopt);

  // While capture is held, drive >100 metadata commits across many keys so any
  // retained old MetadataSnapshot would exhaust max_live_pages_=32 immediately.
  auto drain = [&] {
    while (storage->Writeback(4).outcome_ != MetadataWritebackOutcome::Clean) {}
  };
  auto commit_kv = [&](uint64_t k, std::byte val) {
    for (;;) {
      try {
        Durable(storage->Commit(storage->Read(), {{{42, 0, k}, std::vector<std::byte>(4300, val)}}));
        return;
      } catch (const MetadataViewConflict &) {
        continue;
      }
    }
  };
  for (unsigned k = 0; k < 64; ++k) {
    commit_kv(k, std::byte{1});
    drain();
    if (k % 8 == 7) {
      ASSERT_EQ(storage->Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
    }
  }
  for (unsigned k = 0; k < 64; ++k) {
    commit_kv(k, std::byte{2});
    drain();
    if (k % 8 == 7) {
      ASSERT_EQ(storage->Checkpoint(4).outcome_, MetadataCheckpointOutcome::Durable);
    }
  }
  // Also overwrite source pages before Clone runs.
  for (page_id_t p = 0; p < 4; ++p) {
    write_page(*pages, p, static_cast<char>('a' + p));
  }

  auto cloned = ObjectPageStorage::Clone(storage, std::move(capture));
  for (page_id_t p = 0; p < 4; ++p) {
    const auto snap = read_page(*cloned, p);
    EXPECT_EQ(snap[0], static_cast<char>('A' + p));
    EXPECT_EQ(snap[BUSTUB_PAGE_SIZE - 1], static_cast<char>('A' + p));
    const auto live = read_page(*pages, p);
    EXPECT_EQ(live[0], static_cast<char>('a' + p));
  }
  storage->Close();
}

TEST(FinalPerformanceTest, Commit1GhostBlockResurrectionGcS10ReopenAndFinalReclaim) {
  RetirementFixture f;
  // Disable automatic background GC so the test drives Reclaim deterministically.
  f.config.deployment_.storage_.transactions_->gc_interval_ = std::chrono::hours(1);
  auto storage = OpenStorage(f);
  const ObjectPageOptions options{4, {f.config.deployment_.space_, 5}};
  auto pages = ObjectPageStorage::Create(storage, options);
  pages->EnsurePages(1);

  struct alignas(4096) AlignedPage {
    std::array<char, BUSTUB_PAGE_SIZE> data_{};
  };
  auto write_page = [&](ObjectPageStorage &target, page_id_t pid, char fill) {
    auto buf = std::make_shared<AlignedPage>();
    buf->data_.fill(fill);
    target.Write({PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf}});
  };
  auto read_page = [&](ObjectPageStorage &target, page_id_t pid) -> std::array<char, BUSTUB_PAGE_SIZE> {
    auto buf = std::make_shared<AlignedPage>();
    target.Read(PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf});
    return buf->data_;
  };

  // t0: Write pattern 'A', record its physical allocation ID, then Capture().
  write_page(*pages, 0, 'A');
  const ObjectKey src_obj{pages->Space(), 1};
  const auto resolved_a = storage->Objects().Resolve(src_obj, 0, BUSTUB_PAGE_SIZE);
  ASSERT_EQ(resolved_a.spans_.size(), 1U);
  ASSERT_TRUE(resolved_a.spans_[0].data_.has_value());
  const uint64_t alloc_a = resolved_a.spans_[0].data_->allocation_;

  auto capture = pages->Capture(1, std::nullopt);

  // t1: Foreground overwrites page 0 ('B', then 'C') so alloc_a is detached
  // from src_obj's latest Mapping into PendingRange while pinned only by pins_.
  write_page(*pages, 0, 'B');
  write_page(*pages, 0, 'C');
  // Wait for deferred write completion on alloc_a so Reclaim actively scans
  // PendingRange against pins_ (instead of returning early on Key::Deferred).
  ObjectReclaimResult reclaimed_while_pinned{};
  ASSERT_TRUE(AwaitRetirement([&] {
    reclaimed_while_pinned = storage->ReclaimObject(storage->Objects(), src_obj, alloc_a);
    return reclaimed_while_pinned.pinned_bytes_ > 0;
  }));
  EXPECT_EQ(reclaimed_while_pinned.released_bytes_, 0U);
  EXPECT_GT(reclaimed_while_pinned.pinned_bytes_, 0U);

  // t2 & t3: Clone resurrects SharedUnit 0 -> 1 on alloc_a and releases pins_.
  auto cloned = ObjectPageStorage::Clone(storage, std::move(capture));
  const uint64_t cloned_space = cloned->Space();
  cloned->Seal(1);

  // After pins_ is gone, Reclaim must see SharedUnit=1 and refuse to free alloc_a.
  const auto reclaimed_while_shared = storage->ReclaimObject(storage->Objects(), src_obj, alloc_a);
  EXPECT_EQ(reclaimed_while_shared.released_bytes_, 0U);
  // Another foreground overwrite (exercising S10 reuse path) must not corrupt alloc_a.
  write_page(*pages, 0, 'D');
  EXPECT_EQ(read_page(*cloned, 0)[0], 'A');
  EXPECT_EQ(read_page(*pages, 0)[0], 'D');

  // Reopen storage and verify durable SharedUnit survived restart & data is intact.
  const uint64_t src_space = pages->Space();
  cloned.reset();
  pages.reset();
  storage->Close();

  storage = std::make_shared<NodeStorage>(f.config.deployment_.storage_);
  storage->Open();
  cloned = ObjectPageStorage::Open(storage, cloned_space, options);
  EXPECT_EQ(read_page(*cloned, 0)[0], 'A');
  EXPECT_EQ(read_page(*cloned, 0)[BUSTUB_PAGE_SIZE - 1], 'A');

  // Final closure: retire cloned workspace (SharedUnit 1 -> 0) and verify
  // alloc_a is actually reclaimed with zero permanent orphan leak.
  cloned.reset();
  for (;;) {
    const auto step = ObjectPageStorage::RetireStep(*storage, cloned_space, options);
    if (step == ObjectPageStorage::RetireResult::Completed) break;
    ASSERT_NE(step, ObjectPageStorage::RetireResult::ProtectedRoot);
    if (step != ObjectPageStorage::RetireResult::Progressed) storage->WaitForRetry();
  }
  const uint64_t free_before = storage->Usage().data_.free_bytes_;
  const auto reclaimed_after_drop = storage->ReclaimObject(storage->Objects(), {src_space, 1}, alloc_a);
  EXPECT_GT(reclaimed_after_drop.released_bytes_, 0U);
  EXPECT_GT(storage->Usage().data_.free_bytes_, free_before);
  storage->Close();
}

TEST(FinalPerformanceTest, Commit1SparseCaptureBoundingLeasePageAlignedSplitAndControlBatching) {
  DeviceFixture f;
  // Tight range-per-lease & transaction operation budgets force both page-aligned
  // binary splitting inside Capture() and batched retired-control commits in Clone().
  f.config.deployment_.storage_.objects_->references_.max_ranges_per_lease_ = 4;
  f.config.deployment_.storage_.transactions_->max_operations_ = 4;
  auto storage = OpenStorage(f);
  const ObjectPageOptions options{32, {f.config.deployment_.space_, 5}};
  auto pages = ObjectPageStorage::Create(storage, options);
  pages->EnsurePages(26);

  struct alignas(4096) AlignedPage {
    std::array<char, BUSTUB_PAGE_SIZE> data_{};
  };
  auto write_page = [&](ObjectPageStorage &target, page_id_t pid, char fill) {
    auto buf = std::make_shared<AlignedPage>();
    buf->data_.fill(fill);
    target.Write({PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf}});
  };
  auto read_page = [&](ObjectPageStorage &target, page_id_t pid) -> std::array<char, BUSTUB_PAGE_SIZE> {
    auto buf = std::make_shared<AlignedPage>();
    target.Read(PageBuffer{pid, buf->data_.data(), buf->data_.size(), buf});
    return buf->data_;
  };

  // Write 20 pages individually so they create separate extents (> max_ranges_per_lease_=4).
  for (page_id_t p = 0; p < 20; ++p) {
    write_page(*pages, p, static_cast<char>(0x20 + p));
  }
  // Retire 6 high pages (> max_operations_=4) to produce 6 retired control entries.
  std::array<char, BUSTUB_PAGE_SIZE> link_payload{};
  link_payload.fill('L');
  for (page_id_t p = 20; p < 26; ++p) {
    pages->RetirePage(p, 0, link_payload);
  }
  // Restore page 0 pattern after RetirePage wrote link_payload to page 0.
  write_page(*pages, 0, static_cast<char>(0x20));

  // Select 10 non-contiguous even pages (> kMaxDirectLeasesPerObject=8) -> forces
  // bounding-interval lease + allowed_ranges_ intersection + page-aligned split.
  std::vector<page_id_t> selected;
  for (page_id_t p = 0; p < 20; p += 2) {
    selected.push_back(p);
  }
  auto capture = pages->Capture(26, selected);
  auto cloned = ObjectPageStorage::Clone(storage, std::move(capture));

  // Selected even pages must match; unselected odd pages must stay all-zero holes.
  for (page_id_t p = 0; p < 20; ++p) {
    const auto data = read_page(*cloned, p);
    if (p % 2 == 0) {
      EXPECT_EQ(data[0], static_cast<char>(0x20 + p)) << "page=" << p;
      EXPECT_EQ(data[BUSTUB_PAGE_SIZE - 1], static_cast<char>(0x20 + p)) << "page=" << p;
    } else {
      EXPECT_TRUE(std::all_of(data.begin(), data.end(), [](char c) { return c == 0; }))
          << "unselected page polluted: " << p;
    }
  }
  // All 6 retired control entries must have been copied in batches despite max_operations_=4.
  for (page_id_t p = 20; p < 26; ++p) {
    const auto ctrl = storage->Objects().Control({cloned->Space(), 0}, static_cast<uint64_t>(p) + 1);
    ASSERT_TRUE(ctrl.has_value()) << "missing retired control for page=" << p;
    ASSERT_EQ(ctrl->size(), 2U);
    EXPECT_EQ((*ctrl)[0], std::byte{1});
    EXPECT_EQ((*ctrl)[1], std::byte{2});
  }
  storage->Close();
}

TEST(FinalPerformanceTest, S10BatchedDeferredWriteCompleteAndReopen) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  options.transactions_->deferred_max_bytes_ = unit;
  options.transactions_->deferred_pending_tasks_ = 64;
  options.transactions_->deferred_pending_bytes_ = 64 * unit;
  const ObjectKey k1{1, 101}, k2{1, 102};
  std::vector<uint8_t> expected1(12 * unit, 0);
  std::vector<uint8_t> expected2(12 * unit, 0);
  {
    BlockDevice device(options.device_path_, options.device_);
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Create(f.config.layout_);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Create();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    Durable(allocator.Create());
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    Durable(mapping.Create());
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, options.io_, 0);
    const auto space = mapping.CreateSpace(mapping.Read());
    Durable(space.result_);
    ASSERT_EQ(*space.space_, 1U);
    Durable(mapping.CreateObject(mapping.Read(), k1, 0, ObjectSizeMode::Variable));
    Durable(mapping.CreateObject(mapping.Read(), k2, 0, ObjectSizeMode::Variable));

    ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});
    auto submit_page = [&](ObjectKey key, size_t page_idx, uint8_t tag, std::vector<uint8_t> *model) {
      std::vector<std::byte> buf(unit, static_cast<std::byte>(tag));
      buf.front() = static_cast<std::byte>(page_idx);
      buf.back() = static_cast<std::byte>(tag ^ 0x5AU);
      ObjectMutation op{ObjectOperation::Write, key, page_idx * unit, ObjectSizeMode::Variable, buf};
      ObjectTransaction tx{{std::move(op)}, {}};
      auto sub = pipeline.Submit(tx);
      ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
      sub.ticket_->Wait();
      Durable(sub.ticket_->Result());
      ASSERT_EQ(sub.ticket_->Disposition(), ObjectTransactionDisposition::Durable);
      std::memcpy(model->data() + page_idx * unit, buf.data(), unit);
    };

    // Burst 24 deferred writes (12 per object) so DeferredLoop flushes in batches.
    for (size_t i = 0; i < 12; ++i) {
      submit_page(k1, i, static_cast<uint8_t>(0x10 + i), &expected1);
      submit_page(k2, i, static_cast<uint8_t>(0x40 + i), &expected2);
    }
    ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
    EXPECT_EQ(ObjectMappingAccess::PendingSummary(mapping.Read()).bytes_, 0U);
    EXPECT_FALSE(pipeline.Error());

    // Second round: in-place PlanReuse deferred overwrites across all 24 pages.
    for (size_t i = 0; i < 12; ++i) {
      submit_page(k1, i, static_cast<uint8_t>(0x80 + i), &expected1);
      submit_page(k2, i, static_cast<uint8_t>(0xB0 + i), &expected2);
    }
    ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
    EXPECT_EQ(ObjectMappingAccess::PendingSummary(mapping.Read()).bytes_, 0U);
    EXPECT_FALSE(pipeline.Error());
    pipeline.Close();
  }

  // Reopen from disk and verify every page matches byte-for-byte from Data region.
  {
    BlockDevice device(options.device_path_, options.device_);
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Open();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    allocator.Open();
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    mapping.Open();
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, options.io_, 0);
    const auto view = mapping.Read();
    const auto summary = ObjectMappingAccess::PendingSummary(view);
    EXPECT_EQ(summary.count_, 0U);
    EXPECT_EQ(summary.bytes_, 0U);
    for (const auto &[key, expected] :
         std::vector<std::pair<ObjectKey, const std::vector<uint8_t> *>>{{k1, &expected1}, {k2, &expected2}}) {
      auto read = io.Read(view, key, 0, expected->size());
      read.Wait();
      std::vector<uint8_t> actual(expected->size(), 0);
      read.CopyTo(actual.data(), actual.size());
      EXPECT_EQ(actual, *expected);
    }
  }
}

TEST(FinalPerformanceTest, S10BatchedDeferredRecoveryAndTightIOBudgetCap) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  options.transactions_->deferred_max_bytes_ = unit;
  options.transactions_->deferred_pending_tasks_ = 64;
  options.transactions_->deferred_pending_bytes_ = 64 * unit;
  const ObjectKey key{1, 201};
  std::vector<uint8_t> expected(12 * unit, 0);

  // Stage 1: Persist 12 recoverable Deferred obligations without running DeferredLoop.
  {
    BlockDevice device(options.device_path_, options.device_);
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Create(f.config.layout_);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Create();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    Durable(allocator.Create());
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    Durable(mapping.Create());
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, options.io_, 0);
    const auto space = mapping.CreateSpace(mapping.Read());
    Durable(space.result_);
    ASSERT_EQ(*space.space_, 1U);
    Durable(mapping.CreateObject(mapping.Read(), key, 0, ObjectSizeMode::Variable));
    for (size_t i = 0; i < 12; ++i) {
      const auto view = mapping.Read();
      std::vector<ObjectChange> changes{{ObjectOperation::Write, key, view.Describe(key).version_, i * unit, unit,
                                         ObjectSizeMode::Variable, {}, true}};
      std::vector<CommonInput> bytes(1);
      bytes.front().owned_.assign(unit, static_cast<std::byte>(0x30 + i));
      bytes.front().owned_.front() = static_cast<std::byte>(i);
      auto write = io.WriteCommon(view, &changes, bytes, {}, {});
      ASSERT_TRUE(write.durable_);
      Durable(ObjectMappingAccess::Apply(mapping, view, changes, &*write.reservation_, {}, {bytes.front().owned_}));
      std::memcpy(expected.data() + i * unit, bytes.front().owned_.data(), unit);
    }
    const auto summary = ObjectMappingAccess::PendingSummary(mapping.Read());
    EXPECT_EQ(summary.count_, 12U);
    EXPECT_EQ(summary.bytes_, 12 * unit);
  }

  // Stage 2: Reopen, verify recovered PendingSummary, explicitly CompleteBatch 4 tasks,
  // then drain the remaining 8 under a tight 4-unit IO buffer limit.
  {
    BlockDevice device(options.device_path_, options.device_);
    auto limits = options.io_;
    limits.max_buffer_bytes_ = 8 * unit;
    limits.progress_buffer_bytes_ = 0;
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Open();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    allocator.Open();
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    mapping.Open();
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, limits, 0);

    const auto recovered = ObjectMappingAccess::PendingSummary(mapping.Read());
    ASSERT_EQ(recovered.count_, 12U);
    ASSERT_EQ(recovered.bytes_, 12 * unit);

    // Explicitly flush and CompleteBatch the first 4 tasks via WriteDeferredBatch + CompleteBatch.
    auto first4 = ObjectMappingAccess::Pending(mapping.Read(), 4);
    ASSERT_EQ(first4.size(), 4U);
    std::vector<std::vector<std::byte>> bodies;
    bodies.reserve(first4.size());
    for (const auto &task : first4) {
      IOReadBudget read_budget;
      auto read = ObjectMappingAccess::ReadPayload(mapping, task.payload_, read_budget, {}, {});
      read.Wait();
      bodies.push_back(DecodeMetadataPayload(read));
    }
    {
      ProgressWork progress(true);
      auto batch = io.WriteDeferredBatch(first4, bodies);
      batch.Wait();
      CommonDataWrite done;
      done.batch_.emplace(std::move(batch));
      io.FinishCommon(&done);
    }
    Durable(ObjectMappingAccess::CompleteBatch(mapping, mapping.Read(), first4, 0, first4.size()));
    const auto after4 = ObjectMappingAccess::PendingSummary(mapping.Read());
    EXPECT_EQ(after4.count_, 8U);
    EXPECT_EQ(after4.bytes_, 8 * unit);

    // Start pipeline: DeferredLoop must cap batches to fit max_buffer_bytes_=4*unit and drain all 8.
    ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});
    ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
    EXPECT_EQ(ObjectMappingAccess::PendingSummary(mapping.Read()).bytes_, 0U);
    EXPECT_FALSE(pipeline.Error());
    pipeline.Close();

    // Verify all 12 pages read back identically from Data region.
    const auto view = mapping.Read();
    for (size_t i = 0; i < 12; ++i) {
      auto read = io.Read(view, key, i * unit, unit);
      read.Wait();
      std::vector<uint8_t> actual(unit, 0);
      read.CopyTo(actual.data(), actual.size());
      EXPECT_EQ(std::memcmp(actual.data(), expected.data() + i * unit, unit), 0) << "page=" << i;
    }
  }
}

TEST(FinalPerformanceTest, S10HotPageDeferredCollisionTriggersUrgentDrainAndReuses) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  options.transactions_->deferred_max_bytes_ = unit;
  options.transactions_->deferred_pending_tasks_ = 64;
  options.transactions_->deferred_pending_bytes_ = 64 * unit;
  const ObjectKey key{1, 301};

  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  DataAllocator allocator(metadata, options.objects_->allocator_);
  Durable(allocator.Create());
  ObjectMappingStore mapping(allocator, options.objects_->mapping_);
  Durable(mapping.Create());
  ObjectReferenceManager refs(mapping, options.objects_->references_);
  RegionManager regions(bootstrap);
  ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
              options.objects_->max_write_bytes_, options.io_, 0);
  const auto space = mapping.CreateSpace(mapping.Read());
  Durable(space.result_);
  ASSERT_EQ(*space.space_, 1U);
  Durable(mapping.CreateObject(mapping.Read(), key, 0, ObjectSizeMode::Variable));

  // Persist one pending Deferred write on page 0 without starting DeferredLoop yet.
  {
    const auto view = mapping.Read();
    std::vector<ObjectChange> changes{
        {ObjectOperation::Write, key, view.Describe(key).version_, 0, unit, ObjectSizeMode::Variable, {}, true}};
    std::vector<CommonInput> bytes(1);
    bytes.front().owned_.assign(unit, std::byte{0x11});
    auto write = io.WriteCommon(view, &changes, bytes, {}, {});
    ASSERT_TRUE(write.durable_);
    Durable(ObjectMappingAccess::Apply(mapping, view, changes, &*write.reservation_, {}, {bytes.front().owned_}));
  }

  // Case 1: PlanReuse on that pending page must report blocked_by_deferred = true.
  {
    const auto view = mapping.Read();
    ObjectChange probe{ObjectOperation::Write, key, view.Describe(key).version_, 0, unit, ObjectSizeMode::Variable, {}};
    bool blocked_by_deferred = false;
    EXPECT_FALSE(ObjectMappingAccess::PlanReuse(view, key, 0, unit, unit, &probe, &blocked_by_deferred));
    EXPECT_TRUE(blocked_by_deferred);
  }

  // Case 2: Repeated overwrites on the same hot page through ObjectTransactionPipeline
  // wake DeferredLoop urgently, drain cleanly, and allow PlanReuse once drained.
  ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});
  for (uint8_t round = 0; round < 16; ++round) {
    std::vector<std::byte> payload(unit, static_cast<std::byte>(0x50 + round));
    payload.front() = static_cast<std::byte>(round);
    ObjectMutation op{ObjectOperation::Write, key, 0, ObjectSizeMode::Variable, std::move(payload)};
    ObjectTransaction tx{{std::move(op)}, {}};
    auto sub = pipeline.Submit(tx);
    ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
    sub.ticket_->Wait();
    Durable(sub.ticket_->Result());
    ASSERT_EQ(sub.ticket_->Disposition(), ObjectTransactionDisposition::Durable);
  }
  ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
  EXPECT_FALSE(pipeline.Error());

  // Case 3: Once drained, PlanReuse succeeds and blocked_by_deferred = false.
  {
    const auto view = mapping.Read();
    ObjectChange probe{ObjectOperation::Write, key, view.Describe(key).version_, 0, unit, ObjectSizeMode::Variable, {}};
    bool blocked_by_deferred = true;
    EXPECT_TRUE(ObjectMappingAccess::PlanReuse(view, key, 0, unit, unit, &probe, &blocked_by_deferred));
    EXPECT_FALSE(blocked_by_deferred);
  }
  pipeline.Close();

  auto read = io.Read(mapping.Read(), key, 0, unit);
  read.Wait();
  std::vector<uint8_t> actual(unit, 0);
  read.CopyTo(actual.data(), actual.size());
  EXPECT_EQ(actual.front(), 15U);
  EXPECT_EQ(actual.back(), 0x50U + 15U);
}

TEST(FinalPerformanceTest, CommitLoopGroupCommitSharesSingleJournalBatchForConcurrentWrites) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  options.transactions_->deferred_max_bytes_ = unit;
  options.transactions_->deferred_pending_tasks_ = 64;
  options.transactions_->deferred_pending_bytes_ = 64 * unit;
  constexpr size_t kObjects = 8;
  std::vector<ObjectKey> keys;
  std::vector<std::vector<uint8_t>> expected(kObjects, std::vector<uint8_t>(unit, 0));

  {
    BlockDevice device(options.device_path_, options.device_);
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Create(f.config.layout_);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Create();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    Durable(allocator.Create());
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    Durable(mapping.Create());
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, options.io_, 0);
    const auto space = mapping.CreateSpace(mapping.Read());
    Durable(space.result_);
    ASSERT_EQ(*space.space_, 1U);
    for (size_t i = 0; i < kObjects; ++i) {
      keys.push_back({1, 400 + i});
      Durable(mapping.CreateObject(mapping.Read(), keys.back(), 0, ObjectSizeMode::Variable));
    }

    ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});

    // Hold CommitLoop on a control-only gate commit so all 8 mixed COW+Deferred writes
    // arrive in commit_queue_ together and coalesce into a single Group Commit batch.
    A5SyncGate gate;
    ObjectTransaction blocker{{}, {{{1, 999}, 1, std::vector<std::byte>{std::byte{0xAA}}}}};
    auto blocker_sub = pipeline.Submit(blocker);
    ASSERT_EQ(blocker_sub.admission_, IOAdmission::Accepted);
    ASSERT_TRUE(gate.Entered());

    std::vector<ObjectTransactionTicket> tickets;
    tickets.reserve(kObjects);
    for (size_t i = 0; i < kObjects; ++i) {
      std::vector<std::byte> body(unit, static_cast<std::byte>(0x20 + i));
      body.front() = static_cast<std::byte>(i);
      body.back() = static_cast<std::byte>(0xF0 - i);
      std::memcpy(expected[i].data(), body.data(), unit);
      ObjectMutation op{ObjectOperation::Write, keys[i], 0, ObjectSizeMode::Variable, std::move(body)};
      op.common_only_ = (i % 2 == 0);  // Mix 4 Common/COW + 4 Deferred writes in the same group.
      ObjectTransaction tx{{std::move(op)}, {}};
      auto sub = pipeline.Submit(tx);
      ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
      tickets.push_back(std::move(*sub.ticket_));
    }
    // Give Drive() a moment to finish Common Data writes and enqueue all 8 into commit_queue_.
    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    gate.Release();

    blocker_sub.ticket_->Wait();
    Durable(blocker_sub.ticket_->Result());

    std::set<uint64_t> journal_lsns;
    for (size_t i = 0; i < kObjects; ++i) {
      tickets[i].Wait();
      const auto res = tickets[i].Result();
      Durable(res);
      EXPECT_EQ(tickets[i].Disposition(), ObjectTransactionDisposition::Durable);
      journal_lsns.insert(res.begin_);
    }
    // Group Commit MUST have coalesced multiple transactions into the same Journal batch LSN.
    EXPECT_LT(journal_lsns.size(), kObjects);
    ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
    EXPECT_FALSE(pipeline.Error());
    pipeline.Close();
  }

  // Reopen from disk and verify every COW and Deferred object persisted intact.
  {
    BlockDevice device(options.device_path_, options.device_);
    IOExecutor executor(device, options.io_);
    BootstrapStore bootstrap(executor);
    bootstrap.Open(options.identity_);
    MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
    metadata.Open();
    DataAllocator allocator(metadata, options.objects_->allocator_);
    allocator.Open();
    ObjectMappingStore mapping(allocator, options.objects_->mapping_);
    mapping.Open();
    ObjectReferenceManager refs(mapping, options.objects_->references_);
    RegionManager regions(bootstrap);
    ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
                options.objects_->max_write_bytes_, options.io_, 0);
    const auto view = mapping.Read();
    EXPECT_EQ(ObjectMappingAccess::PendingSummary(view).count_, 0U);
    for (size_t i = 0; i < kObjects; ++i) {
      auto read = io.Read(view, keys[i], 0, unit);
      read.Wait();
      std::vector<uint8_t> actual(unit, 0);
      read.CopyTo(actual.data(), actual.size());
      EXPECT_EQ(actual, expected[i]) << "object=" << i;
    }
  }
}

TEST(FinalPerformanceTest, CommitLoopGroupCommitPlanFullSplitAndSingleTxIsolation) {
  DeviceFixture f;
  auto options = f.config.deployment_.storage_;
  const auto unit = options.objects_->allocator_.allocation_bytes_;
  // Tight max_update_entries_ forces ApplyBatch to throw ObjectMappingPlanFull when
  // 8 writes coalesce, verifying transparent binary-split fallback.
  options.objects_->mapping_.max_update_entries_ = 16;
  options.transactions_->deferred_max_bytes_ = unit;
  options.transactions_->deferred_pending_tasks_ = 64;
  options.transactions_->deferred_pending_bytes_ = 64 * unit;
  constexpr size_t kObjects = 8;
  std::vector<ObjectKey> keys;

  BlockDevice device(options.device_path_, options.device_);
  IOExecutor executor(device, options.io_);
  BootstrapStore bootstrap(executor);
  bootstrap.Create(f.config.layout_);
  bootstrap.Open(options.identity_);
  MetadataEngine metadata(bootstrap, options.journal_identity_, options.journal_, options.metadata_);
  metadata.Create();
  DataAllocator allocator(metadata, options.objects_->allocator_);
  Durable(allocator.Create());
  ObjectMappingStore mapping(allocator, options.objects_->mapping_);
  Durable(mapping.Create());
  ObjectReferenceManager refs(mapping, options.objects_->references_);
  RegionManager regions(bootstrap);
  ObjectIO io(regions, executor, allocator, mapping, refs, options.objects_->max_read_bytes_,
              options.objects_->max_write_bytes_, options.io_, 0);
  const auto space = mapping.CreateSpace(mapping.Read());
  Durable(space.result_);
  ASSERT_EQ(*space.space_, 1U);
  for (size_t i = 0; i < kObjects; ++i) {
    keys.push_back({1, 500 + i});
    Durable(mapping.CreateObject(mapping.Read(), keys.back(), 0, ObjectSizeMode::Variable));
  }

  ObjectTransactionPipeline pipeline(io, mapping, refs, *options.transactions_, {});

  // 1. Force 8 writes into the same CommitLoop batch under max_update_entries_=16 -> must split & succeed.
  {
    A5SyncGate gate;
    ObjectTransaction blocker{{}, {{{1, 998}, 1, std::vector<std::byte>{std::byte{0x11}}}}};
    auto blocker_sub = pipeline.Submit(blocker);
    ASSERT_EQ(blocker_sub.admission_, IOAdmission::Accepted);
    ASSERT_TRUE(gate.Entered());

    std::vector<ObjectTransactionTicket> tickets;
    for (size_t i = 0; i < kObjects; ++i) {
      ObjectMutation op{ObjectOperation::Write, keys[i], 0, ObjectSizeMode::Variable,
                        std::vector<std::byte>(unit, static_cast<std::byte>(0x60 + i))};
      ObjectTransaction tx{{std::move(op)}, {}};
      auto sub = pipeline.Submit(tx);
      ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
      tickets.push_back(std::move(*sub.ticket_));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    gate.Release();
    blocker_sub.ticket_->Wait();
    Durable(blocker_sub.ticket_->Result());
    for (size_t i = 0; i < kObjects; ++i) {
      tickets[i].Wait();
      Durable(tickets[i].Result());
      EXPECT_EQ(tickets[i].Disposition(), ObjectTransactionDisposition::Durable);
    }
  }

  // 2. Single-transaction isolation: queue 4 valid writes (keys[4..7]) + 1 duplicate Create
  // on already-existing keys[0] in the SAME Group Commit batch. ApplyBatch throws
  // ObjectMappingError::AlreadyExists; binary-split MUST still commit all 4 valid writes
  // Durable and fail ONLY the duplicate Create without poisoning the pipeline.
  {
    A5SyncGate gate;
    ObjectTransaction blocker{{}, {{{1, 997}, 1, std::vector<std::byte>{std::byte{0x22}}}}};
    auto blocker_sub = pipeline.Submit(blocker);
    ASSERT_EQ(blocker_sub.admission_, IOAdmission::Accepted);
    ASSERT_TRUE(gate.Entered());

    std::vector<ObjectTransactionTicket> valid_tickets;
    for (size_t i = 4; i < 8; ++i) {
      ObjectMutation op{ObjectOperation::Write, keys[i], 0, ObjectSizeMode::Variable,
                        std::vector<std::byte>(unit, static_cast<std::byte>(0x90 + i))};
      ObjectTransaction tx{{std::move(op)}, {}};
      auto sub = pipeline.Submit(tx);
      ASSERT_EQ(sub.admission_, IOAdmission::Accepted);
      valid_tickets.push_back(std::move(*sub.ticket_));
    }
    ObjectMutation dup_create{ObjectOperation::Create, keys[0], 0, ObjectSizeMode::Variable, {}};
    ObjectTransaction bad_tx{{std::move(dup_create)}, {}};
    auto bad_sub = pipeline.Submit(bad_tx);
    ASSERT_EQ(bad_sub.admission_, IOAdmission::Accepted);

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    gate.Release();
    blocker_sub.ticket_->Wait();
    Durable(blocker_sub.ticket_->Result());

    for (auto &t : valid_tickets) {
      t.Wait();
      Durable(t.Result());
      EXPECT_EQ(t.Disposition(), ObjectTransactionDisposition::Durable);
    }
    bad_sub.ticket_->Wait();
    EXPECT_EQ(bad_sub.ticket_->Disposition(), ObjectTransactionDisposition::Failed);
    EXPECT_EQ(bad_sub.ticket_->Result().outcome_, JournalOutcome::NotCommitted);
    ASSERT_TRUE(bad_sub.ticket_->Result().error_);
    EXPECT_THAT([&] { std::rethrow_exception(bad_sub.ticket_->Result().error_); },
                testing::Throws<ObjectMappingError>(
                    testing::Property(&ObjectMappingError::Code, ObjectMappingErrorCode::AlreadyExists)));
  }

  ASSERT_TRUE(AwaitRetirement([&] { return ObjectMappingAccess::PendingSummary(mapping.Read()).count_ == 0; }));
  EXPECT_FALSE(pipeline.Error());
  pipeline.Close();
}
}  // namespace bustub
