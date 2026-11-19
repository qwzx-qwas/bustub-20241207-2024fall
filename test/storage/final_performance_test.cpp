// Focused final-acceptance contracts. All IO uses existing production components.
#include <sys/wait.h>
#include <unistd.h>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <optional>
#include <vector>

#include "../../src/storage/disk/object_transaction_internal.h"
#include "../../tools/bustub-node/storage_config.h"
#include "common/byte_codec.h"
#include "distributed/client_protocol.h"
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
#include "storage/disk/node_storage.h"

namespace bustub {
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
}  // namespace bustub
