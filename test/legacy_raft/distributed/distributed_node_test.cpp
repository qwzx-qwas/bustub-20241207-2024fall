//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// distributed_node_test.cpp
//
//===----------------------------------------------------------------------===//

#include <fcntl.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>              // NOLINT(build/c++11)
#include <condition_variable>  // NOLINT(build/c++11)
#include <filesystem>
#include <future>  // NOLINT(build/c++11)
#include <memory>
#include <mutex>  // NOLINT(build/c++11)
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <thread>  // NOLINT(build/c++11)

#include "distributed/client.h"
#include "distributed/node.h"
#include "gtest/gtest.h"
#include "raft/snapshot_store.h"
#include "storage/disk/object_io.h"
#include "storage/disk/object_reference.h"
#include "storage/disk/object_transaction.h"

namespace bustub {

class DistributedNodeTestPeer {
 public:
  using WriteHandle = std::shared_ptr<DistributedNode::ActiveWrite>;
  static void EnableDiagnostics(DistributedNode &node) {
    if (node.fatal_diagnostic_fd_ < 0) {
      node.fatal_diagnostic_fd_ = open("/dev/null", O_WRONLY | O_CLOEXEC);
      if (node.fatal_diagnostic_fd_ < 0) throw std::runtime_error("test diagnostic descriptor failed");
    }
  }
  static auto Fatal(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    EXPECT_EQ(node.fatal_error_ != nullptr, node.first_fatal_.Recorded());
    return node.fatal_error_ != nullptr;
  }
  static auto FatalMessage(DistributedNode &node) -> std::string {
    std::lock_guard lock(node.mutex_);
    if (!node.fatal_error_) return "none";
    try {
      std::rethrow_exception(node.fatal_error_);
    } catch (const std::exception &e) {
      return e.what();
    } catch (...) {
      return "non-std";
    }
  }
  static auto Stopping(DistributedNode &node) -> bool { return node.stopping_.load(std::memory_order_acquire); }
  static auto Claimed(DistributedNode &node, const WriteHandle &write) -> bool {
    std::lock_guard lock(node.mutex_);
    return write->claimed_;
  }
  static auto ClaimsEmpty(DistributedNode &node) -> bool {
    std::lock_guard lock(node.mutex_);
    return node.writes_.empty() && node.clients_.empty() && node.table_writes_.empty() &&
           node.catalog_writes_.empty() && node.write_bytes_ == 0;
  }
  static auto ReadFailure(DistributedNode &node, std::exception_ptr error, bool stopping) -> ClientResponseV1 {
    std::lock_guard lock(node.mutex_);
    DistributedNode::RequestState state;
    state.read_ = node.raft_node_->BusinessTasks().Submit(
        0, false, [error]() -> PublishedSqlRead { std::rethrow_exception(error); });
    if (!state.read_) throw std::runtime_error("test read admission failed");
    node.raft_node_->BusinessTasks().Drain();
    node.stopping_.store(stopping, std::memory_order_release);
    auto response = node.StepRead({900, ClientReadConsistency::STALE, "SELECT 1;"}, state);
    if (!response) throw std::runtime_error("test read did not finish");
    return *response;
  }
  static void InvalidResponse(DistributedNode &node) {
    std::lock_guard lock(node.mutex_);
    node.config_.node_id_ = 0;  // EncodeResponse must reject this internal invariant.
  }
  static auto Response(DistributedNode &node, const WriteHandle &write) -> std::optional<ClientResponseV1> {
    std::lock_guard lock(node.mutex_);
    return write->response_;
  }
  static auto StagePrepareFailure(DistributedNode &node, bool window) -> WriteHandle {
    std::lock_guard lock(node.mutex_);
    auto active = std::make_shared<DistributedNode::ActiveWrite>();
    active->sequence_ = ++node.next_write_;
    active->client_id_ = 123;
    active->request_id_ = 1;
    active->window_ = window;
    active->proposal_term_ = node.raft_node_->CurrentTerm();
    active->work_ = node.raft_node_->BusinessTasks().Submit(
        0, false, []() -> DistributedNode::WriteWork { throw std::runtime_error("internal prepare read failure"); });
    node.clients_[123].emplace(1, active->sequence_);
    node.writes_.emplace(active->sequence_, active);
    node.Wake();
    return active;
  }
  static auto StageBatch(DistributedNode &node, bool window, bool corrupt = false) -> std::vector<WriteHandle> {
    std::lock_guard lock(node.mutex_);
    std::vector<WriteHandle> writes;
    for (size_t n = 0; n < 3; ++n) {
      auto active = std::make_shared<DistributedNode::ActiveWrite>();
      active->sequence_ = ++node.next_write_;
      active->client_id_ = 100 + n;
      active->request_id_ = 2;
      active->window_ = window;
      active->sql_ = "INSERT INTO isolated VALUES (" + std::to_string(11 + n) + ");";
      active->request_fingerprint_ = ComputeWriteIntentFingerprintV1(active->sql_);
      active->proposal_term_ = node.raft_node_->CurrentTerm();
      active->command_limit_ = node.config_.max_write_command_bytes_;
      active->plan_ = std::make_shared<SqlWritePlan>(node.state_machine_->AnalyzeSql(
          active->sql_, active->client_id_, active->request_id_, active->request_fingerprint_));
      auto batch = node.state_machine_->PrepareSql(*active->plan_, active->client_id_, active->request_id_,
                                                   active->request_fingerprint_, active->command_limit_);
      if (!batch) throw std::runtime_error("test plan unexpectedly stale");
      batch->format_version_ = window ? 3 : 2;
      if (n == 1) ++batch->expected_start_schema_epoch_;  // A committed-state precondition refusal.
      active->prepared_ = DistributedNode::WriteWork{DistributedNode::WriteWork::Phase::PREPARE,
                                                     RequestDisposition::NEW_REQUEST,
                                                     CommandBatchCodec::Encode(*batch),
                                                     {},
                                                     false};
      if (corrupt && n == 1) active->prepared_->bytes_.resize(1);
      ++node.table_writes_[active->plan_->table_].plans_;
      node.clients_[active->client_id_].emplace(active->request_id_, active->sequence_);
      node.writes_.emplace(active->sequence_, active);
      if (!node.AcquireWrite(active)) throw std::runtime_error("independent test keys blocked");
      writes.push_back(active);
    }
    // The next request in W1's session must wait through W1's retry and apply.
    auto next = std::make_shared<DistributedNode::ActiveWrite>();
    next->sequence_ = ++node.next_write_;
    next->client_id_ = 100;
    next->request_id_ = 3;
    next->window_ = window;
    next->sql_ = "DELETE FROM isolated WHERE id=11;";
    next->request_fingerprint_ = ComputeWriteIntentFingerprintV1(next->sql_);
    next->proposal_term_ = node.raft_node_->CurrentTerm();
    next->command_limit_ = node.config_.max_write_command_bytes_;
    node.clients_[100].emplace(3, next->sequence_);
    node.writes_.emplace(next->sequence_, next);
    writes.push_back(next);
    node.ReconcileActiveWrite();
    if (next->work_ || next->plan_ || next->prepared_ || next->proposal_index_)
      throw std::runtime_error("session head gate was bypassed");
    node.Wake();
    return writes;
  }
};

namespace {

auto AllocateLoopbackPorts(size_t count) -> std::vector<uint16_t> {
  std::set<uint16_t> unique;
  while (unique.size() < count) {
    const auto socket_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (socket_fd < 0) {
      throw std::runtime_error("cannot allocate loopback test socket");
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (bind(socket_fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0) {
      close(socket_fd);
      throw std::runtime_error("cannot reserve loopback test port");
    }
    socklen_t size = sizeof(address);
    if (getsockname(socket_fd, reinterpret_cast<sockaddr *>(&address), &size) != 0) {
      close(socket_fd);
      throw std::runtime_error("cannot inspect loopback test port");
    }
    unique.insert(ntohs(address.sin_port));
    close(socket_fd);
  }
  return {unique.begin(), unique.end()};
}

class PolicyNodeCluster {
 public:
  PolicyNodeCluster() {
    root_ = std::filesystem::temp_directory_path() / ("bustub-policy-node-" + std::to_string(getpid()));
    std::filesystem::remove_all(root_);
    const auto ports = AllocateLoopbackPorts(6);
    for (size_t n = 0; n < nodes_.size(); ++n) {
      DistributedNodeConfig config;
      config.node_id_ = n + 1;
      config.group_id_ = "policy";
      config.data_directory_ = root_ / std::to_string(n + 1);
      config.raft_listen_ = {"127.0.0.1", ports[n]};
      config.client_listen_ = {"127.0.0.1", ports[n + 3]};
      for (size_t peer = 0; peer < nodes_.size(); ++peer)
        if (peer != n)
          config.peers_.emplace(peer + 1,
                                DistributedPeerConfig{{"127.0.0.1", ports[peer]}, {"127.0.0.1", ports[peer + 3]}});
      config.election_timeout_min_ms_ = 60 + 40 * n;
      config.election_timeout_max_ms_ = 90 + 40 * n;
      config.heartbeat_interval_ms_ = 10;
      config.tick_interval_ms_ = 2;
      config.client_timeout_ms_ = 3000;
      config.buffer_pool_size_ = 64;
      nodes_[n] = DistributedNode::Open(config);
      DistributedNodeTestPeer::EnableDiagnostics(*nodes_[n]);
      nodes_[n]->Start();
    }
    AwaitLeader();
  }
  ~PolicyNodeCluster() {
    for (auto &node : nodes_) node.reset();
    std::filesystem::remove_all(root_);
  }
  void AwaitLeader() {
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < end) {
      for (auto &node : nodes_) {
        if (node->IsRunning() && node->HandleRequest(ClientStatusRequestV1{1}).leader_ready_) {
          node_ = node.get();
          return;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    throw std::runtime_error("policy test leader did not become ready");
  }
  auto Send(const ClientRequestV1 &request) -> ClientResponseV1 {
    return DistributedClient::Send(node_->ClientEndpoint(), request, 4000);
  }
  DistributedNode *node_{nullptr};

 private:
  std::array<std::unique_ptr<DistributedNode>, 3> nodes_;
  std::filesystem::path root_;
};

class ThreeNodeInProcessCluster {
 public:
  explicit ThreeNodeInProcessCluster(uint64_t snapshot_threshold_entries = 10000)
      : root_(std::filesystem::temp_directory_path() / ("bustub-production-node-test-" + std::to_string(getpid()))),
        storage_(std::make_shared<PosixDurableStorage>()) {
    storage_->RemoveTree(root_);
    const auto ports = AllocateLoopbackPorts(6);
    for (size_t offset = 0; offset < 3; offset++) {
      raft_endpoints_[offset] = {"127.0.0.1", ports[offset]};
      client_endpoints_[offset] = {"127.0.0.1", ports[offset + 3]};
    }
    for (size_t offset = 0; offset < 3; offset++) {
      const auto id = static_cast<NodeId>(offset) + NodeId{1};
      std::map<NodeId, DistributedPeerConfig> peers;
      for (size_t peer_offset = 0; peer_offset < 3; peer_offset++) {
        const auto peer_id = static_cast<NodeId>(peer_offset) + NodeId{1};
        if (peer_id != id) {
          peers.emplace(peer_id, DistributedPeerConfig{raft_endpoints_[peer_offset], client_endpoints_[peer_offset]});
        }
      }
      configs_[offset] = {id,
                          "production-test",
                          root_ / ("node-" + std::to_string(id)),
                          raft_endpoints_[offset],
                          client_endpoints_[offset],
                          std::move(peers),
                          200,
                          400,
                          50,
                          10,
                          2000,
                          64,
                          snapshot_threshold_entries};
      nodes_[offset] = DistributedNode::Open(configs_[offset], storage_);
    }
    for (auto &node : nodes_) {
      node->Start();
    }
  }

  ~ThreeNodeInProcessCluster() {
    for (auto &node : nodes_) {
      node.reset();
    }
    storage_->RemoveTree(root_);
  }

  auto AwaitLeader(std::optional<NodeId> excluded = std::nullopt) -> NodeId {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
      for (NodeId id = 1; id <= 3; id++) {
        if ((excluded.has_value() && id == *excluded) || nodes_[id - 1] == nullptr) {
          continue;
        }
        try {
          const auto response =
              DistributedClient::Send(client_endpoints_[id - 1], ClientStatusRequestV1{next_status_request_++}, 300);
          if (response.status_ == ClientResponseStatus::OK && response.leader_ready_ && response.leader_id_ == id &&
              response.commit_index_ >= 1 && response.last_applied_ >= 1) {
            return id;
          }
        } catch (const std::exception &) {
          continue;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    throw std::runtime_error("timed out waiting for a production Leader");
  }

  void AwaitCommit(uint64_t index) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
      bool complete = true;
      for (NodeId id = 1; id <= 3; id++) {
        if (nodes_[id - 1] == nullptr) {
          continue;
        }
        try {
          const auto response =
              DistributedClient::Send(client_endpoints_[id - 1], ClientStatusRequestV1{next_status_request_++}, 300);
          complete &= response.commit_index_ >= index && response.last_applied_ >= index &&
                      response.published_applied_index_ >= index;
        } catch (const std::exception &) {
          complete = false;
        }
      }
      if (complete) {
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    std::string detail = "timed out waiting for all production nodes to Apply index=" + std::to_string(index) + ":";
    for (NodeId id = 1; id <= 3; id++) {
      if (nodes_[id - 1] == nullptr) {
        detail += " node" + std::to_string(id) + "=stopped";
        continue;
      }
      try {
        const auto r =
            DistributedClient::Send(client_endpoints_[id - 1], ClientStatusRequestV1{next_status_request_++}, 300);
        detail += " node" + std::to_string(id) + "(term=" + std::to_string(r.term_) +
                  ",ready=" + std::to_string(r.leader_ready_ ? 1 : 0) +
                  ",leader=" + std::to_string(r.leader_id_.value_or(0)) +
                  ",status=" + std::to_string(static_cast<int>(r.status_)) +
                  ",commit=" + std::to_string(r.commit_index_) +
                  ",applied=" + std::to_string(r.last_applied_) +
                  ",pub=" + std::to_string(r.published_applied_index_) +
                  ",snap=" + std::to_string(r.snapshot_base_index_) +
                  ",fatal=" + std::to_string(nodes_[id - 1]->HasFatalError() ? 1 : 0) + ")";
      } catch (const std::exception &e) {
        detail += " node" + std::to_string(id) + "(err=" + e.what() +
                  ",fatal=" + DistributedNodeTestPeer::FatalMessage(*nodes_[id - 1]) + ")";
      }
    }
    throw std::runtime_error(detail);
  }

  void AwaitSnapshotBase(NodeId id, uint64_t index) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    ClientResponseV1 last{};
    std::string last_err;
    while (std::chrono::steady_clock::now() < deadline) {
      try {
        const auto response =
            DistributedClient::Send(client_endpoints_[id - 1], ClientStatusRequestV1{next_status_request_++}, 500);
        last = response;
        if (response.status_ == ClientResponseStatus::OK && response.snapshot_base_index_ >= index &&
            response.published_applied_index_ >= index) {
          return;
        }
      } catch (const std::exception &e) {
        last_err = e.what();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    throw std::runtime_error("timed out waiting for production snapshot base (id=" + std::to_string(id) +
                             " target=" + std::to_string(index) + " status=" + std::to_string(static_cast<int>(last.status_)) +
                             " commit=" + std::to_string(last.commit_index_) + " applied=" + std::to_string(last.last_applied_) +
                             " pub=" + std::to_string(last.published_applied_index_) +
                             " snap=" + std::to_string(last.snapshot_base_index_) +
                             " fatal=" + DistributedNodeTestPeer::FatalMessage(*nodes_[id - 1]) + " err=" + last_err + ")");
  }

  void AwaitSnapshotGenerationCount(NodeId id, size_t expected, uint64_t minimum_published_index = 0) {
    const auto snapshot_directory = configs_.at(id - 1).data_directory_ / "raft" / "snapshots";
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      size_t count = 0;
      for (const auto &entry : storage_->ListDirectory(snapshot_directory)) {
        count += entry.rfind("SNAPSHOT-", 0) == 0 && entry.find(".tmp") == std::string::npos ? 1 : 0;
      }
      if (count == expected &&
          (minimum_published_index == 0 || LatestSnapshot(id).last_included_index_ >= minimum_published_index)) {
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    throw std::runtime_error("timed out waiting for retained snapshot generations");
  }

  void CorruptLatestSnapshot(NodeId id) {
    const auto snapshot_directory = configs_.at(id - 1).data_directory_ / "raft" / "snapshots";
    std::vector<std::string> snapshots;
    for (const auto &entry : storage_->ListDirectory(snapshot_directory)) {
      if (entry.rfind("SNAPSHOT-", 0) == 0 && entry.find(".tmp") == std::string::npos) {
        snapshots.push_back(entry);
      }
    }
    if (snapshots.size() != 2) {
      throw std::runtime_error("latest-snapshot corruption requires exactly two retained generations");
    }
    const auto path = snapshot_directory / snapshots.back();
    auto bytes = storage_->ReadFile(path, SnapshotStore::MAX_SNAPSHOT_BYTES + 4096);
    bytes[bytes.size() / 2] ^= std::byte{1};
    storage_->WriteFile(path, bytes);
    storage_->SyncFile(path);
  }

  auto LogJournalSize(NodeId id) -> uint64_t {
    return storage_->FileSize(configs_.at(id - 1).data_directory_ / "raft" / "log" / "LOG-MUTATIONS");
  }

  auto AwaitLogJournalGrowth(NodeId id, uint64_t previous_size) -> uint64_t {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (std::chrono::steady_clock::now() < deadline) {
      const auto current_size = LogJournalSize(id);
      if (current_size > previous_size) {
        return current_size;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    throw std::runtime_error("timed out waiting for a durable Raft proposal");
  }

  void CorruptLogJournal(NodeId id) {
    const auto path = configs_.at(id - 1).data_directory_ / "raft" / "log" / "LOG-MUTATIONS";
    auto bytes = storage_->ReadFile(path, static_cast<size_t>(storage_->FileSize(path)));
    if (bytes.empty()) {
      throw std::runtime_error("cannot corrupt an empty Raft log journal");
    }
    bytes[bytes.size() / 2] ^= std::byte{1};
    storage_->WriteFile(path, bytes);
    storage_->SyncFile(path);
  }

  auto Send(NodeId id, const ClientRequestV1 &request) -> ClientResponseV1 {
    return DistributedClient::Send(client_endpoints_.at(id - 1), request, 4000);
  }

  auto LatestSnapshot(NodeId id) -> RaftSnapshot {
    auto snapshots = SnapshotStore::Open(configs_.at(id - 1).data_directory_ / "raft" / "snapshots", storage_);
    const auto latest = snapshots->Latest();
    if (!latest.has_value()) {
      throw std::runtime_error("node has no published snapshot");
    }
    return *latest;
  }

  auto SnapshotCurrentBytes(NodeId id) -> std::vector<std::byte> {
    return storage_->ReadFile(configs_.at(id - 1).data_directory_ / "raft" / "snapshots" / "CURRENT", 4096);
  }

  auto ProbeStaleSnapshotAsPeer(NodeId from, NodeId to, uint64_t term, const RaftSnapshot &snapshot)
      -> InstallSnapshotResponse {
    constexpr size_t chunk_bytes = 64U * 1024U;
    auto snapshots = SnapshotStore::Open(configs_.at(from - 1).data_directory_ / "raft" / "snapshots", storage_);
    auto first_chunk = snapshots->ReadPayloadChunk(snapshot, 0, chunk_bytes);
    constexpr uint64_t request_id = 0xdecafbadULL;
    std::mutex response_mutex;
    std::condition_variable response_cv;
    std::optional<InstallSnapshotResponse> observed;
    TcpRaftTransport probe(from, "production-test", raft_endpoints_.at(from - 1), {{to, raft_endpoints_.at(to - 1)}});
    probe.Start([&](RaftEnvelope envelope) {
      if (envelope.from_ == to && envelope.to_ == from &&
          std::holds_alternative<InstallSnapshotResponse>(envelope.message_)) {
        const auto &response = std::get<InstallSnapshotResponse>(envelope.message_);
        if (response.request_id_ == request_id) {
          {
            std::lock_guard lock(response_mutex);
            observed = response;
          }
          response_cv.notify_all();
        }
      }
    });
    probe.Send(
        {from, to,
         InstallSnapshotRequest{term, from, request_id, snapshot.snapshot_id_, snapshot.last_included_index_,
                                snapshot.last_included_term_, 0, snapshot.payload_size_, snapshot.payload_checksum_,
                                first_chunk.size() == snapshot.payload_size_, std::move(first_chunk)},
         "production-test"});
    {
      std::unique_lock lock(response_mutex);
      static_cast<void>(response_cv.wait_for(lock, std::chrono::seconds(3), [&] { return observed.has_value(); }));
    }
    probe.Stop();
    if (!observed.has_value()) {
      throw std::runtime_error("stale snapshot probe received no InstallSnapshotResponse");
    }
    return *observed;
  }

  void StopAndDestroy(NodeId id) { nodes_.at(id - 1).reset(); }

  void Pause(NodeId id) { nodes_.at(id - 1)->Stop(); }

  void Resume(NodeId id) { nodes_.at(id - 1)->Start(); }

  void StopAll() {
    for (auto &node : nodes_) {
      node.reset();
    }
  }

  void Restart(NodeId id) {
    nodes_.at(id - 1) = DistributedNode::Open(configs_.at(id - 1), storage_);
    nodes_.at(id - 1)->Start();
  }

 private:
  std::filesystem::path root_;
  std::shared_ptr<PosixDurableStorage> storage_;
  std::array<TcpEndpoint, 3> raft_endpoints_;
  std::array<TcpEndpoint, 3> client_endpoints_;
  std::array<DistributedNodeConfig, 3> configs_;
  std::array<std::unique_ptr<DistributedNode>, 3> nodes_;
  uint64_t next_status_request_{1000};
};

}  // namespace

TEST(DistributedNodeTest, PartialClientFrameDoesNotBlockOthersAndStreamServesFurtherRequests) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  const auto created = cluster.Send(
      leader, ClientWriteRequestV1{991, 1, "CREATE TABLE stream_test(id int PRIMARY KEY, balance int);"});
  ASSERT_EQ(created.status_, ClientResponseStatus::COMMITTED);
  const auto endpoint = TcpEndpoint::Parse(created.leader_address_);
  struct Socket {
    int fd_{socket(AF_INET, SOCK_STREAM, 0)};
    ~Socket() { if (fd_ >= 0) close(fd_); }
  } stream;
  ASSERT_GE(stream.fd_, 0);
  timeval timeout{4, 0};
  ASSERT_EQ(setsockopt(stream.fd_, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)), 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(endpoint.port_);
  ASSERT_EQ(connect(stream.fd_, reinterpret_cast<sockaddr *>(&address), sizeof(address)), 0);
  const auto read = ClientProtocolCodec::EncodeRequest(
      ClientReadRequestV1{101, ClientReadConsistency::LINEARIZABLE, "SELECT balance FROM stream_test WHERE id = 7;"});
  ASSERT_EQ(send(stream.fd_, read.data(), 7, MSG_NOSIGNAL), 7);
  // Leave a real frame unfinished while another connection executes a write.
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{991, 2, "INSERT INTO stream_test VALUES (7, 17);"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(send(stream.fd_, read.data() + 7, read.size() - 7, MSG_NOSIGNAL), static_cast<ssize_t>(read.size() - 7));
  auto receive = [&] {
    std::vector<std::byte> frame(ClientProtocolCodec::FRAME_PREFIX_BYTES);
    auto exact = [&](size_t begin, size_t end) {
      while (begin < end) {
        const auto n = recv(stream.fd_, frame.data() + begin, end - begin, 0);
        if (n <= 0) throw std::runtime_error("client stream did not return a complete response");
        begin += n;
      }
    };
    exact(0, frame.size());
    const auto prefix = frame.size();
    frame.resize(prefix + ClientProtocolCodec::PayloadSizeFromPrefix(frame) + sizeof(uint32_t));
    exact(prefix, frame.size());
    return ClientProtocolCodec::DecodeResponse(frame);
  };
  const auto first = receive();
  ASSERT_EQ(first.status_, ClientResponseStatus::OK);
  EXPECT_EQ(first.request_id_, 101);
  EXPECT_EQ(ClientQueryResultCodec::Decode(first.payload_).rows_, (std::vector<std::vector<std::string>>{{"17"}}));
  const auto update = ClientProtocolCodec::EncodeRequest(
      ClientWriteRequestV1{992, 1, "UPDATE stream_test SET balance = balance + 7 WHERE id = 7;"});
  ASSERT_EQ(send(stream.fd_, update.data(), update.size(), MSG_NOSIGNAL), static_cast<ssize_t>(update.size()));
  ASSERT_EQ(receive().status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(send(stream.fd_, read.data(), read.size(), MSG_NOSIGNAL), static_cast<ssize_t>(read.size()));
  const auto last = receive();
  ASSERT_EQ(last.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(last.payload_).rows_, (std::vector<std::vector<std::string>>{{"24"}}));
}

// M6-IT02: three production assemblies communicate only through the stable TCP protocols and real node directories.
TEST(DistributedNodeTest, TcpWriteReadLeaderChangeRetryAndReopenCatchup) {
  ThreeNodeInProcessCluster cluster;
  const auto first_leader = cluster.AwaitLeader();
  const auto follower = first_leader == 1 ? NodeId{2} : NodeId{1};

  const auto routed = cluster.Send(
      follower,
      ClientWriteRequestV1{900, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32), balance int);"});
  EXPECT_EQ(routed.status_, ClientResponseStatus::NOT_LEADER);
  EXPECT_EQ(routed.leader_id_, first_leader);
  EXPECT_FALSE(routed.leader_address_.empty());

  EXPECT_EQ(cluster.Send(first_leader, ClientWriteRequestV1{900, 1, "CREATE TABLE accounts(value int);"}).status_,
            ClientResponseStatus::REJECTED);
  EXPECT_EQ(cluster
                .Send(first_leader,
                      ClientWriteRequestV1{900, 1,
                                           "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32), balance int);"})
                .status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_EQ(
      cluster.Send(first_leader, ClientWriteRequestV1{900, 2, "CREATE UNIQUE INDEX accounts_name ON accounts(name);"})
          .status_,
      ClientResponseStatus::REJECTED);
  EXPECT_EQ(cluster
                .Send(first_leader,
                      ClientWriteRequestV1{900, 2, "INSERT INTO accounts VALUES (2, 'two', 20), (1, 'one', 10);"})
                .status_,
            ClientResponseStatus::COMMITTED);
  EXPECT_EQ(
      cluster.Send(first_leader, ClientWriteRequestV1{900, 3, "CREATE INDEX accounts_name ON accounts(name);"}).status_,
      ClientResponseStatus::COMMITTED);
  const auto uncertain = cluster.Send(
      first_leader, ClientWriteRequestV1{900, 4, "UPDATE accounts SET balance = balance + 7 WHERE id <= 2;"});
  ASSERT_EQ(uncertain.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(WriteResponseCodec::Decode(uncertain.payload_).commit_index_, 5);
  cluster.AwaitCommit(5);

  const auto linear =
      cluster.Send(first_leader, ClientReadRequestV1{100, ClientReadConsistency::LINEARIZABLE,
                                                     "SELECT id, name, balance FROM accounts ORDER BY id;"});
  ASSERT_EQ(linear.status_, ClientResponseStatus::OK);
  ASSERT_TRUE(linear.read_timestamp_.has_value());
  EXPECT_GE(*linear.read_timestamp_, 5);
  EXPECT_GE(*linear.read_timestamp_, linear.commit_index_);
  const auto linear_result = ClientQueryResultCodec::Decode(linear.payload_);
  EXPECT_EQ(linear_result.columns_, (std::vector<std::string>{"accounts.id", "accounts.name", "accounts.balance"}));
  EXPECT_EQ(linear_result.rows_, (std::vector<std::vector<std::string>>{{"1", "one", "17"}, {"2", "two", "27"}}));

  for (NodeId id = 1; id <= 3; id++) {
    const auto stale =
        cluster.Send(id, ClientReadRequestV1{200 + id, ClientReadConsistency::STALE, "SELECT count(*) FROM accounts;"});
    ASSERT_EQ(stale.status_, ClientResponseStatus::OK);
    EXPECT_EQ(stale.read_timestamp_, stale.published_applied_index_);
    EXPECT_EQ(ClientQueryResultCodec::Decode(stale.payload_).rows_, (std::vector<std::vector<std::string>>{{"2"}}));
  }

  cluster.StopAndDestroy(first_leader);
  const auto second_leader = cluster.AwaitLeader(first_leader);
  ASSERT_NE(second_leader, first_leader);
  const auto retry = cluster.Send(
      second_leader, ClientWriteRequestV1{900, 4, "UPDATE accounts SET balance = balance + 7 WHERE id <= 2;"});
  EXPECT_EQ(retry.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(retry.payload_, uncertain.payload_);

  const auto journal_before_mismatch = cluster.LogJournalSize(second_leader);
  const auto changed_retry =
      cluster.Send(second_leader, ClientWriteRequestV1{900, 4, "UPDATE accounts SET balance = 999 WHERE id <= 2;"});
  EXPECT_EQ(changed_retry.status_, ClientResponseStatus::REJECTED);
  EXPECT_EQ(std::string(reinterpret_cast<const char *>(changed_retry.payload_.data()), changed_retry.payload_.size()),
            "request payload does not match request identity");
  EXPECT_EQ(cluster.LogJournalSize(second_leader), journal_before_mismatch);
  const auto unchanged = cluster.Send(
      second_leader,
      ClientReadRequestV1{250, ClientReadConsistency::LINEARIZABLE, "SELECT id, balance FROM accounts ORDER BY id;"});
  ASSERT_EQ(unchanged.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(unchanged.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "17"}, {"2", "27"}}));

  const auto after_switch =
      cluster.Send(second_leader, ClientWriteRequestV1{900, 5, "DELETE FROM accounts WHERE id = 1;"});
  ASSERT_EQ(after_switch.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(WriteResponseCodec::Decode(after_switch.payload_).commit_index_, 7);

  cluster.Restart(first_leader);
  cluster.AwaitCommit(7);
  const auto recovered = cluster.Send(
      first_leader,
      ClientReadRequestV1{300, ClientReadConsistency::STALE, "SELECT id, name, balance FROM accounts ORDER BY id;"});
  ASSERT_EQ(recovered.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).columns_,
            (std::vector<std::string>{"accounts.id", "accounts.name", "accounts.balance"}));
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"2", "two", "27"}}));
}

// E2E-05 TCP prerequisite: an in-process follower receives a canonical snapshot over real TCP, then applies S+1.
TEST(DistributedNodeTest, TcpSnapshotCatchupThenSuffixApply) {
  ThreeNodeInProcessCluster cluster(4);
  const auto leader = cluster.AwaitLeader();
  NodeId lagging_follower = 1;
  while (lagging_follower == leader) {
    lagging_follower++;
  }

  const auto create = cluster.Send(
      leader, ClientWriteRequestV1{901, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));"});
  ASSERT_EQ(create.status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(WriteResponseCodec::Decode(create.payload_).commit_index_, 2);
  cluster.AwaitCommit(2);
  cluster.StopAndDestroy(lagging_follower);

  ASSERT_EQ(
      cluster.Send(leader, ClientWriteRequestV1{901, 2, "INSERT INTO accounts VALUES (2, 'two'), (1, 'one');"}).status_,
      ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{901, 3, "CREATE INDEX accounts_name ON accounts(name);"}).status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitSnapshotBase(leader, 4);

  const auto suffix =
      cluster.Send(leader, ClientWriteRequestV1{901, 4, "UPDATE accounts SET name = 'updated' WHERE id <= 2;"});
  ASSERT_EQ(suffix.status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(WriteResponseCodec::Decode(suffix.payload_).commit_index_, 5);
  cluster.AwaitCommit(5);

  cluster.Restart(lagging_follower);
  cluster.AwaitCommit(5);
  cluster.AwaitSnapshotBase(lagging_follower, 4);

  const auto recovered = cluster.Send(
      lagging_follower, ClientReadRequestV1{400, ClientReadConsistency::STALE,
                                            "SELECT id, name FROM accounts WHERE name = 'updated' ORDER BY id;"});
  const std::string recovered_message(reinterpret_cast<const char *>(recovered.payload_.data()),
                                      recovered.payload_.size());
  ASSERT_EQ(recovered.status_, ClientResponseStatus::OK) << recovered_message;
  EXPECT_EQ(recovered.snapshot_base_index_, 4);
  EXPECT_GE(recovered.published_applied_index_, 5);
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "updated"}, {"2", "updated"}}));
  // Applying request 4 after Snapshot@4 also proves that requests 1..3 were restored in SessionTable: an empty
  // session table would classify request 4 as a sequence gap and fail-stop before this read could succeed.

  // E2E-15 TCP prerequisite: replay Snapshot@4 only after this Follower has applied suffix index 5.
  const auto delayed_snapshot = cluster.LatestSnapshot(leader);
  ASSERT_EQ(delayed_snapshot.last_included_index_, 4);
  const auto current_before = cluster.SnapshotCurrentBytes(lagging_follower);
  const auto status_before = cluster.Send(lagging_follower, ClientStatusRequestV1{450});
  cluster.StopAndDestroy(leader);
  const auto stale_response =
      cluster.ProbeStaleSnapshotAsPeer(leader, lagging_follower, status_before.term_ + 1, delayed_snapshot);
  EXPECT_EQ(stale_response.term_, status_before.term_ + 1);
  EXPECT_EQ(stale_response.request_id_, 0xdecafbadULL);
  EXPECT_TRUE(stale_response.success_);
  EXPECT_TRUE(stale_response.stale_);
  EXPECT_TRUE(stale_response.complete_);
  EXPECT_GE(stale_response.match_index_, status_before.published_applied_index_);
  EXPECT_EQ(stale_response.next_offset_, 0);
  const auto status_after = cluster.Send(lagging_follower, ClientStatusRequestV1{451});
  EXPECT_EQ(cluster.SnapshotCurrentBytes(lagging_follower), current_before);
  EXPECT_EQ(status_after.snapshot_base_index_, status_before.snapshot_base_index_);
  EXPECT_EQ(status_after.commit_index_, status_before.commit_index_);
  EXPECT_EQ(status_after.last_applied_, status_before.last_applied_);
  EXPECT_EQ(status_after.published_applied_index_, status_before.published_applied_index_);

  cluster.Restart(leader);
  const auto current_leader = cluster.AwaitLeader();
  const auto after_stale =
      cluster.Send(current_leader, ClientWriteRequestV1{901, 5, "INSERT INTO accounts VALUES (3, 'after-stale');"});
  ASSERT_EQ(after_stale.status_, ClientResponseStatus::COMMITTED);
  const auto after_stale_index = WriteResponseCodec::Decode(after_stale.payload_).commit_index_;
  cluster.AwaitCommit(after_stale_index);
  const auto continued =
      cluster.Send(lagging_follower, ClientReadRequestV1{452, ClientReadConsistency::STALE,
                                                         "SELECT id, name FROM accounts WHERE name = 'after-stale';"});
  ASSERT_EQ(continued.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(continued.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"3", "after-stale"}}));
}

// E2E-07 TCP prerequisite: every in-process node rebuilds from Snapshot@S plus a committed suffix, then advances OIDs.
TEST(DistributedNodeTest, FullClusterRestartPreservesSessionsAndContinuesDdl) {
  ThreeNodeInProcessCluster cluster(4);
  auto leader = cluster.AwaitLeader();
  ASSERT_EQ(
      cluster.Send(leader, ClientWriteRequestV1{902, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));"})
          .status_,
      ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{902, 2, "INSERT INTO accounts VALUES (1, 'one');"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{902, 3, "CREATE INDEX accounts_name ON accounts(name);"}).status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitSnapshotBase(leader, 4);
  const auto before_restart =
      cluster.Send(leader, ClientWriteRequestV1{902, 4, "UPDATE accounts SET name = 'updated' WHERE id = 1;"});
  ASSERT_EQ(before_restart.status_, ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(WriteResponseCodec::Decode(before_restart.payload_).commit_index_);

  cluster.StopAll();
  cluster.Restart(3);
  cluster.Restart(1);
  cluster.Restart(2);
  leader = cluster.AwaitLeader();

  const auto retry =
      cluster.Send(leader, ClientWriteRequestV1{902, 4, "UPDATE accounts SET name = 'updated' WHERE id = 1;"});
  ASSERT_EQ(retry.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(retry.payload_, before_restart.payload_);
  ASSERT_EQ(
      cluster
          .Send(leader, ClientWriteRequestV1{902, 5, "CREATE TABLE ledger(code bigint PRIMARY KEY, note varchar(32));"})
          .status_,
      ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{902, 6, "INSERT INTO ledger VALUES (10, 'ten');"}).status_,
            ClientResponseStatus::COMMITTED);
  const auto continued_ddl =
      cluster.Send(leader, ClientWriteRequestV1{902, 7, "CREATE INDEX ledger_note ON ledger(note);"});
  ASSERT_EQ(continued_ddl.status_, ClientResponseStatus::COMMITTED);
  const auto final_index = WriteResponseCodec::Decode(continued_ddl.payload_).commit_index_;
  cluster.AwaitCommit(final_index);

  for (NodeId id = 1; id <= 3; id++) {
    const auto accounts =
        cluster.Send(id, ClientReadRequestV1{500 + id, ClientReadConsistency::STALE,
                                             "SELECT id, name FROM accounts WHERE name = 'updated';"});
    ASSERT_EQ(accounts.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(accounts.payload_).rows_,
              (std::vector<std::vector<std::string>>{{"1", "updated"}}));
    const auto ledger = cluster.Send(id, ClientReadRequestV1{600 + id, ClientReadConsistency::STALE,
                                                             "SELECT code, note FROM ledger WHERE note = 'ten';"});
    ASSERT_EQ(ledger.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(ledger.payload_).rows_,
              (std::vector<std::vector<std::string>>{{"10", "ten"}}));
  }
}

// E2E-11 TCP prerequisite: with every peer stopped, startup rejects damaged latest state and replays the bridge.
TEST(DistributedNodeTest, CorruptLatestSnapshotFallsBackAndReplaysBridge) {
  ThreeNodeInProcessCluster cluster(2);
  const auto leader = cluster.AwaitLeader();
  ASSERT_EQ(
      cluster.Send(leader, ClientWriteRequestV1{903, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));"})
          .status_,
      ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(2);
  constexpr NodeId recovery_node = 1;
  cluster.AwaitSnapshotBase(recovery_node, 2);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{903, 2, "INSERT INTO accounts VALUES (1, 'one');"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{903, 3, "CREATE INDEX accounts_name ON accounts(name);"}).status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(4);

  cluster.AwaitSnapshotGenerationCount(recovery_node, 2);
  const auto suffix =
      cluster.Send(leader, ClientWriteRequestV1{903, 4, "UPDATE accounts SET name = 'bridged' WHERE id = 1;"});
  ASSERT_EQ(suffix.status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(WriteResponseCodec::Decode(suffix.payload_).commit_index_, 5);
  cluster.AwaitCommit(5);

  cluster.StopAll();
  cluster.CorruptLatestSnapshot(recovery_node);
  cluster.Restart(recovery_node);
  cluster.AwaitCommit(5);
  const auto recovered = cluster.Send(
      recovery_node,
      ClientReadRequestV1{700, ClientReadConsistency::STALE, "SELECT id, name FROM accounts WHERE name = 'bridged';"});
  ASSERT_EQ(recovered.status_, ClientResponseStatus::OK);
  EXPECT_EQ(recovered.snapshot_base_index_, 2);
  EXPECT_EQ(recovered.published_applied_index_, 5);
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "bridged"}}));
}

// If the fully validated latest snapshot is exactly at H.commit, an older
// damaged bridge is no longer authoritative and can be atomically rebased.
TEST(DistributedNodeTest, FullyCoveringLatestSnapshotRebuildsDamagedBridgeLatestOnly) {
  ThreeNodeInProcessCluster cluster(2);
  const auto leader = cluster.AwaitLeader();
  ASSERT_EQ(
      cluster
          .Send(leader,
                ClientWriteRequestV1{909, 1, "CREATE TABLE fallback_latest(id int PRIMARY KEY, note varchar(32));"})
          .status_,
      ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(2);
  constexpr NodeId recovery_node = 1;
  cluster.AwaitSnapshotBase(recovery_node, 2);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{909, 2, "INSERT INTO fallback_latest VALUES (1, 'from-latest');"})
                .status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{909, 3, "CREATE INDEX fallback_note ON fallback_latest(note);"})
                .status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(4);
  // A complete candidate file can precede CURRENT publication. The log's
  // snapshot base denotes the oldest retained recovery bridge, not latest.
  cluster.AwaitSnapshotGenerationCount(recovery_node, 2, 4);
  ASSERT_EQ(cluster.LatestSnapshot(recovery_node).last_included_index_, 4);

  cluster.StopAll();
  cluster.CorruptLogJournal(recovery_node);
  ASSERT_NO_THROW(cluster.Restart(recovery_node));
  cluster.AwaitCommit(4);
  cluster.AwaitSnapshotGenerationCount(recovery_node, 1);
  auto recovered =
      cluster.Send(recovery_node,
                   ClientReadRequestV1{710, ClientReadConsistency::STALE,
                                       "SELECT id, note FROM fallback_latest WHERE note = 'from-latest' ORDER BY id;"});
  ASSERT_EQ(recovered.status_, ClientResponseStatus::OK);
  EXPECT_EQ(recovered.snapshot_base_index_, 4);
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "from-latest"}}));

  // The rebased journal and single retained generation must themselves survive
  // another cold reopen without relying on the now-deleted previous snapshot.
  cluster.StopAndDestroy(recovery_node);
  ASSERT_NO_THROW(cluster.Restart(recovery_node));
  recovered =
      cluster.Send(recovery_node,
                   ClientReadRequestV1{711, ClientReadConsistency::STALE,
                                       "SELECT id, note FROM fallback_latest WHERE note = 'from-latest' ORDER BY id;"});
  ASSERT_EQ(recovered.status_, ClientResponseStatus::OK);
  EXPECT_EQ(recovered.snapshot_base_index_, 4);
  EXPECT_EQ(ClientQueryResultCodec::Decode(recovered.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "from-latest"}}));
}

// E2E-02/E2E-09 TCP prerequisite: former quorum ACKs authorize neither a new write nor ReadIndex after isolation.
TEST(DistributedNodeTest, IsolatedLeaderTimesOutAndItsUncommittedSuffixIsReplaced) {
  ThreeNodeInProcessCluster cluster;
  const auto old_leader = cluster.AwaitLeader();
  ASSERT_EQ(cluster
                .Send(old_leader,
                      ClientWriteRequestV1{904, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));"})
                .status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(old_leader, ClientWriteRequestV1{904, 2,
      "INSERT INTO accounts VALUES (1, 'initial');"}).status_, ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(3);
  const auto before_isolation = cluster.Send(old_leader, ClientReadRequestV1{799,
      ClientReadConsistency::LINEARIZABLE, "SELECT id, name FROM accounts ORDER BY id;"});
  ASSERT_EQ(before_isolation.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(before_isolation.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "initial"}}));

  std::vector<NodeId> majority;
  for (NodeId id = 1; id <= 3; id++) {
    if (id != old_leader) {
      majority.push_back(id);
      cluster.StopAndDestroy(id);
    }
  }
  const auto isolated_write =
      cluster.Send(old_leader, ClientWriteRequestV1{904, 3, "INSERT INTO accounts VALUES (9, 'must-not-commit');"});
  EXPECT_EQ(isolated_write.status_, ClientResponseStatus::TIMEOUT);
  EXPECT_EQ(isolated_write.commit_index_, 3);
  // This later read must start a new round; the successful pre-isolation round
  // cannot authorize it even though the former leader's local data is intact.
  const auto isolated_read = cluster.Send(
      old_leader, ClientReadRequestV1{800, ClientReadConsistency::LINEARIZABLE, "SELECT count(*) FROM accounts;"});
  EXPECT_EQ(isolated_read.status_, ClientResponseStatus::TIMEOUT);
  EXPECT_FALSE(isolated_read.read_timestamp_.has_value());

  cluster.StopAndDestroy(old_leader);
  cluster.Restart(majority[0]);
  cluster.Restart(majority[1]);
  const auto new_leader = cluster.AwaitLeader(old_leader);
  ASSERT_NE(new_leader, old_leader);
  cluster.Restart(old_leader);
  cluster.AwaitCommit(4);

  const auto after_replacement = cluster.Send(
      old_leader, ClientReadRequestV1{801, ClientReadConsistency::STALE, "SELECT id, name FROM accounts;"});
  ASSERT_EQ(after_replacement.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(after_replacement.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "initial"}}));

  const auto retry =
      cluster.Send(new_leader, ClientWriteRequestV1{904, 3, "INSERT INTO accounts VALUES (9, 'must-not-commit');"});
  ASSERT_EQ(retry.status_, ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(WriteResponseCodec::Decode(retry.payload_).commit_index_);
}

// Catalog modifications retain the global dependency barrier and same-client deduplication.
TEST(DistributedNodeTest, ConcurrentDdlRetainsCatalogBarrierAndRequestIdentity) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  const auto journal_before = cluster.LogJournalSize(leader);

  std::vector<NodeId> followers;
  for (NodeId id = 1; id <= 3; id++) {
    if (id != leader) {
      followers.push_back(id);
      cluster.StopAndDestroy(id);
    }
  }

  ClientResponseV1 first_response;
  ClientResponseV1 duplicate_response;
  ClientResponseV1 second_response;
  std::exception_ptr first_error;
  std::exception_ptr duplicate_error;
  std::exception_ptr second_error;
  std::thread first([&] {
    try {
      first_response = cluster.Send(
          leader, ClientWriteRequestV1{906, 1, "CREATE TABLE first_gate(id int PRIMARY KEY, note varchar(32));"});
    } catch (...) {
      first_error = std::current_exception();
    }
  });
  const auto journal_after_first = cluster.AwaitLogJournalGrowth(leader, journal_before);

  const auto changed_active = cluster.Send(
      leader, ClientWriteRequestV1{906, 1, "CREATE TABLE changed_gate(id int PRIMARY KEY, note varchar(32));"});
  EXPECT_EQ(changed_active.status_, ClientResponseStatus::REJECTED);
  EXPECT_EQ(std::string(reinterpret_cast<const char *>(changed_active.payload_.data()), changed_active.payload_.size()),
            "request payload does not match request identity");
  EXPECT_EQ(cluster.LogJournalSize(leader), journal_after_first);
  const auto changed_table_probe =
      cluster.Send(leader, ClientReadRequestV1{1199, ClientReadConsistency::STALE, "SELECT * FROM changed_gate;"});
  EXPECT_EQ(changed_table_probe.status_, ClientResponseStatus::REJECTED);

  std::thread duplicate([&] {
    try {
      duplicate_response = cluster.Send(
          leader, ClientWriteRequestV1{906, 1, "CREATE TABLE first_gate(id int PRIMARY KEY, note varchar(32));"});
    } catch (...) {
      duplicate_error = std::current_exception();
    }
  });
  std::thread second([&] {
    try {
      second_response = cluster.Send(
          leader, ClientWriteRequestV1{907, 1, "CREATE TABLE second_gate(id int PRIMARY KEY, amount bigint);"});
    } catch (...) {
      second_error = std::current_exception();
    }
  });

  first.join();
  duplicate.join();
  second.join();
  ASSERT_EQ(first_error, nullptr);
  ASSERT_EQ(duplicate_error, nullptr);
  ASSERT_EQ(second_error, nullptr);
  EXPECT_EQ(first_response.status_, ClientResponseStatus::TIMEOUT);
  EXPECT_EQ(duplicate_response.status_, ClientResponseStatus::TIMEOUT);
  EXPECT_EQ(second_response.status_, ClientResponseStatus::TIMEOUT);
  EXPECT_EQ(cluster.LogJournalSize(leader), journal_after_first);

  cluster.Restart(followers.front());
  // One restarted follower is enough to acknowledge the original durable
  // proposal before its election deadline; only then bring back the third node.
  cluster.AwaitCommit(2);
  cluster.Restart(followers.back());
  cluster.AwaitCommit(2);
  const auto first_retry = cluster.Send(
      leader, ClientWriteRequestV1{906, 1, "CREATE TABLE first_gate(id int PRIMARY KEY, note varchar(32));"});
  ASSERT_EQ(first_retry.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(WriteResponseCodec::Decode(first_retry.payload_).commit_index_, 2);
  const auto duplicate_retry = cluster.Send(
      leader, ClientWriteRequestV1{906, 1, "CREATE TABLE first_gate(id int PRIMARY KEY, note varchar(32));"});
  EXPECT_EQ(duplicate_retry.payload_, first_retry.payload_);

  const auto second_retry = cluster.Send(
      leader, ClientWriteRequestV1{907, 1, "CREATE TABLE second_gate(id int PRIMARY KEY, amount bigint);"});
  ASSERT_EQ(second_retry.status_, ClientResponseStatus::COMMITTED);
  EXPECT_EQ(WriteResponseCodec::Decode(second_retry.payload_).commit_index_, 3);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{906, 2, "INSERT INTO first_gate VALUES (11, 'eleven');"}).status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{907, 2, "INSERT INTO second_gate VALUES (22, 2200);"}).status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(5);

  const auto first_rows = cluster.Send(
      followers.front(),
      ClientReadRequestV1{1200, ClientReadConsistency::STALE, "SELECT id, note FROM first_gate ORDER BY id;"});
  ASSERT_EQ(first_rows.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(first_rows.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"11", "eleven"}}));
  const auto second_rows = cluster.Send(
      followers.back(),
      ClientReadRequestV1{1201, ClientReadConsistency::STALE, "SELECT id, amount FROM second_gate ORDER BY id;"});
  ASSERT_EQ(second_rows.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(second_rows.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"22", "2200"}}));
}

// Keep the old process object alive so its in-memory ActiveWrite must reconcile
// an overwritten proposal, first with no result for the old request and then
// after a later-term Leader commits that identity with a different payload.
TEST(DistributedNodeTest, LiveOldLeaderClearsOverwrittenProposalAfterDifferentPayloadCommitsElsewhere) {
  ThreeNodeInProcessCluster cluster;
  const auto old_leader = cluster.AwaitLeader();
  ASSERT_EQ(cluster
                .Send(old_leader,
                      ClientWriteRequestV1{908, 1, "CREATE TABLE live_heal(id int PRIMARY KEY, note varchar(32));"})
                .status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(2);

  std::vector<NodeId> majority;
  for (NodeId id = 1; id <= 3; id++) {
    if (id != old_leader) {
      majority.push_back(id);
      cluster.StopAndDestroy(id);
    }
  }
  const auto uncertain = cluster.Send(
      old_leader, ClientWriteRequestV1{908, 2, "INSERT INTO live_heal VALUES (7, 'committed-after-heal');"});
  ASSERT_EQ(uncertain.status_, ClientResponseStatus::TIMEOUT);
  ASSERT_EQ(uncertain.commit_index_, 2);

  // Stop networking and ticks without destroying the object or its active gate.
  cluster.Pause(old_leader);
  cluster.Restart(majority.front());
  cluster.Restart(majority.back());
  const auto new_leader = cluster.AwaitLeader(old_leader);
  ASSERT_NE(new_leader, old_leader);
  // Replacing index 3 with the new leader's NOOP publishes that index without
  // executing the old request. A missing session result here is normal.
  cluster.Pause(new_leader);
  cluster.Resume(old_leader);
  cluster.Resume(new_leader);
  cluster.AwaitCommit(3);
  const auto before_retry = cluster.Send(old_leader, ClientStatusRequestV1{1298});
  ASSERT_EQ(before_retry.status_, ClientResponseStatus::OK);
  const auto untouched = cluster.Send(
      old_leader, ClientReadRequestV1{1299, ClientReadConsistency::STALE, "SELECT id, note FROM live_heal;"});
  ASSERT_EQ(untouched.status_, ClientResponseStatus::OK);
  EXPECT_TRUE(ClientQueryResultCodec::Decode(untouched.payload_).rows_.empty());

  const std::string winning_sql = "INSERT INTO live_heal VALUES (7, 'winner-after-heal');";
  const auto committed_elsewhere = cluster.Send(new_leader, ClientWriteRequestV1{908, 2, winning_sql});
  ASSERT_EQ(committed_elsewhere.status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(WriteResponseCodec::Decode(committed_elsewhere.payload_).commit_index_, 4);

  cluster.AwaitCommit(4);
  const auto old_status = cluster.Send(old_leader, ClientStatusRequestV1{1300});
  EXPECT_EQ(old_status.status_, ClientResponseStatus::OK);
  EXPECT_GE(old_status.published_applied_index_, 4);

  const auto journal_before_reject = cluster.LogJournalSize(new_leader);
  const auto rejected_original = cluster.Send(
      new_leader, ClientWriteRequestV1{908, 2, "INSERT INTO live_heal VALUES (7, 'committed-after-heal');"});
  ASSERT_EQ(rejected_original.status_, ClientResponseStatus::REJECTED);
  EXPECT_EQ(
      std::string(reinterpret_cast<const char *>(rejected_original.payload_.data()), rejected_original.payload_.size()),
      "request payload does not match request identity");
  EXPECT_EQ(cluster.LogJournalSize(new_leader), journal_before_reject);
  const auto winning_retry = cluster.Send(new_leader, ClientWriteRequestV1{908, 2, winning_sql});
  EXPECT_EQ(winning_retry.payload_, committed_elsewhere.payload_);
  EXPECT_EQ(cluster.LogJournalSize(new_leader), journal_before_reject);

  const auto healed = cluster.Send(old_leader, ClientReadRequestV1{1301, ClientReadConsistency::STALE,
                                                                   "SELECT id, note FROM live_heal ORDER BY id;"});
  ASSERT_EQ(healed.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(healed.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"7", "winner-after-heal"}}));
}

// E2E-12 TCP prerequisite: real TCP reads racing a large Apply observe only the complete old or new batch.
TEST(DistributedNodeTest, ConcurrentReadsObserveOnlyWholeMultiRowBatch) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  NodeId reader_node = leader == 1 ? NodeId{2} : NodeId{1};
  ASSERT_EQ(
      cluster.Send(leader, ClientWriteRequestV1{905, 1, "CREATE TABLE accounts(id int PRIMARY KEY, name varchar(32));"})
          .status_,
      ClientResponseStatus::COMMITTED);

  constexpr size_t row_count = 300;
  std::ostringstream insert;
  insert << "INSERT INTO accounts VALUES ";
  for (size_t id = 1; id <= row_count; id++) {
    if (id != 1) {
      insert << ',';
    }
    insert << '(' << id << ", 'before')";
  }
  insert << ';';
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{905, 2, insert.str()}).status_, ClientResponseStatus::COMMITTED);
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{905, 3, "CREATE INDEX accounts_name ON accounts(name);"}).status_,
            ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(4);

  std::atomic<bool> update_finished{false};
  std::exception_ptr reader_error;
  std::vector<std::pair<uint64_t, uint64_t>> observations;
  std::thread reader([&] {
    try {
      uint64_t request_id = 900;
      do {
        const auto response =
            cluster.Send(reader_node, ClientReadRequestV1{request_id++, ClientReadConsistency::STALE,
                                                          "SELECT count(*) FROM accounts WHERE name = 'before';"});
        if (response.status_ != ClientResponseStatus::OK || !response.read_timestamp_.has_value()) {
          throw std::runtime_error("concurrent stale read did not return a published timestamp");
        }
        const auto result = ClientQueryResultCodec::Decode(response.payload_);
        if (result.rows_.size() != 1 || result.rows_[0].size() != 1) {
          throw std::runtime_error("concurrent count query returned an invalid shape");
        }
        observations.emplace_back(std::stoull(result.rows_[0][0]), *response.read_timestamp_);
      } while (!update_finished.load() || observations.size() < 2);
    } catch (...) {
      reader_error = std::current_exception();
    }
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  const auto update =
      cluster.Send(leader, ClientWriteRequestV1{905, 4, "UPDATE accounts SET name = 'after' WHERE id <= 300;"});
  update_finished = true;
  reader.join();
  ASSERT_EQ(reader_error, nullptr);
  ASSERT_EQ(update.status_, ClientResponseStatus::COMMITTED);
  cluster.AwaitCommit(WriteResponseCodec::Decode(update.payload_).commit_index_);
  ASSERT_FALSE(observations.empty());
  for (const auto &[count, read_timestamp] : observations) {
    EXPECT_TRUE(count == row_count || count == 0) << "partial batch became visible at read index " << read_timestamp;
  }
  const auto final = cluster.Send(
      reader_node,
      ClientReadRequestV1{999, ClientReadConsistency::STALE, "SELECT count(*) FROM accounts WHERE name = 'after';"});
  ASSERT_EQ(final.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(final.payload_).rows_,
            (std::vector<std::vector<std::string>>{{std::to_string(row_count)}}));
}

// Exercise admission while durable writes occupy Raft, through actual TCP and
// SQL. No client retry may hide a stranded read context. Previously completed
// writes give an independent lower bound for each read's published timestamp.
TEST(DistributedNodeTest, ConcurrentLinearReadsAndWritesDoNotStrandContexts) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  ASSERT_EQ(cluster.Send(leader, ClientWriteRequestV1{991, 1,
      "CREATE TABLE read_rounds(id int PRIMARY KEY, amount int);"}).status_, ClientResponseStatus::COMMITTED);
  const auto inserted = cluster.Send(leader, ClientWriteRequestV1{991, 2,
      "INSERT INTO read_rounds VALUES (7, 0);"});
  ASSERT_EQ(inserted.status_, ClientResponseStatus::COMMITTED);
  const auto initial_index = WriteResponseCodec::Decode(inserted.payload_).commit_index_;
  std::atomic<uint64_t> minimum_commit{initial_index};
  std::atomic<size_t> successful{0};
  std::promise<void> start;
  const auto go = start.get_future().share();
  std::vector<std::future<void>> readers;
  for (size_t client = 0; client < 8; ++client) readers.emplace_back(std::async(std::launch::async, [&, client, go] {
    go.wait();
    try {
      int previous = 0;
      for (size_t n = 0; n < 12; ++n) {
        const auto required = minimum_commit.load();
        const auto result = cluster.Send(leader, ClientReadRequestV1{5000 + client * 100 + n,
            ClientReadConsistency::LINEARIZABLE, "SELECT amount FROM read_rounds WHERE id = 7;"});
        ASSERT_EQ(result.status_, ClientResponseStatus::OK) << "client=" << client << " read=" << n;
        ASSERT_TRUE(result.read_timestamp_.has_value());
        EXPECT_GE(*result.read_timestamp_, required);
        const auto rows = ClientQueryResultCodec::Decode(result.payload_).rows_;
        ASSERT_EQ(rows.size(), 1);
        ASSERT_EQ(rows[0].size(), 1);
        const auto amount = std::stoi(rows[0][0]);
        EXPECT_GE(amount, previous);
        EXPECT_GE(amount, static_cast<int>(required - initial_index));
        EXPECT_LE(amount, 6);
        previous = amount;
        ++successful;
      }
    } catch (const std::exception &error) { ADD_FAILURE() << error.what(); }
  }));
  start.set_value();
  for (uint64_t request = 3; request < 9; ++request) {
    const auto result = cluster.Send(leader, ClientWriteRequestV1{991, request,
        "UPDATE read_rounds SET amount = amount + 1 WHERE id = 7;"});
    EXPECT_EQ(result.status_, ClientResponseStatus::COMMITTED);
    if (result.status_ == ClientResponseStatus::COMMITTED)
      minimum_commit = WriteResponseCodec::Decode(result.payload_).commit_index_;
  }
  for (auto &reader : readers) reader.get();
  EXPECT_EQ(successful.load(), 96);
  const auto final = cluster.Send(leader, ClientReadRequestV1{9001, ClientReadConsistency::LINEARIZABLE,
      "SELECT id, amount FROM read_rounds;"});
  ASSERT_EQ(final.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(final.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"7", "6"}}));
}

TEST(DistributedNodeTest, WindowRejectsOversizeRowsDuringPrepareWithoutDirtyMutations) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  const auto write = [&](uint64_t request, const std::string &sql) {
    return cluster.Send(leader, ClientWriteRequestV1{12345, request, sql, true});
  };
  ASSERT_EQ(write(1, "CREATE TABLE wide(id int PRIMARY KEY, tag int, a varchar(5000), b varchar(5000));").status_,
            ClientResponseStatus::COMMITTED);
  ASSERT_EQ(write(2, "CREATE INDEX tags ON wide(tag);").status_, ClientResponseStatus::COMMITTED);
  // 26 physical header/fixed bytes plus 4038 payload bytes = 4064.
  const std::string a(2000, 'a');
  const std::string b(2038, 'b');
  ASSERT_EQ(write(3, "INSERT INTO wide VALUES (1, 7, '" + a + "', '" + b + "');").status_,
            ClientResponseStatus::COMMITTED);
  const auto insert_sql = "INSERT INTO wide VALUES (2, 8, '" + a + "', '" + b + "x');";
  const auto insert = write(4, insert_sql);
  EXPECT_EQ(insert.status_, ClientResponseStatus::DURABLE_REJECTED);
  EXPECT_EQ(write(4, insert_sql).payload_, insert.payload_);
  EXPECT_EQ(write(5, "UPDATE wide SET tag=9, b='" + b + "x' WHERE id=1;").status_,
            ClientResponseStatus::DURABLE_REJECTED);
  const auto read = cluster.Send(leader, ClientReadRequestV1{9000, ClientReadConsistency::LINEARIZABLE,
                                                             "SELECT id, tag, b FROM wide WHERE tag=7;"});
  ASSERT_EQ(read.status_, ClientResponseStatus::OK);
  EXPECT_EQ(ClientQueryResultCodec::Decode(read.payload_).rows_,
            (std::vector<std::vector<std::string>>{{"1", "7", b}}));
  const auto missing = cluster.Send(leader, ClientReadRequestV1{9001, ClientReadConsistency::LINEARIZABLE,
                                                                "SELECT id FROM wide WHERE tag=8 OR tag=9;"});
  ASSERT_EQ(missing.status_, ClientResponseStatus::OK);
  EXPECT_TRUE(ClientQueryResultCodec::Decode(missing.payload_).rows_.empty());
  EXPECT_EQ(write(6, "UPDATE wide SET b='" + std::string(2038, 'c') + "' WHERE id=1;").status_,
            ClientResponseStatus::COMMITTED);
}

TEST(DistributedNodeTest, VarcharEqualityMissesAndNumericRangesKeepTheirSemantics) {
  ThreeNodeInProcessCluster cluster;
  const auto leader = cluster.AwaitLeader();
  uint64_t request = 0;
  uint64_t read_request = 0;
  const auto write = [&](const std::string &sql) {
    ++request;
    return cluster.Send(leader, ClientWriteRequestV1{12346, request, sql, true, request - 1});
  };
  const auto read = [&](const std::string &sql) {
    return cluster.Send(leader, ClientReadRequestV1{++read_request, ClientReadConsistency::LINEARIZABLE, sql});
  };
  for (const auto length : {8, 60, 119}) {
    SCOPED_TRACE(length);
    const auto table = "keys" + std::to_string(length);
    const std::string key(length, 'k');
    ASSERT_EQ(
        write("CREATE TABLE " + table + "(id varchar(" + std::to_string(length) + ") PRIMARY KEY, n int);").status_,
        ClientResponseStatus::COMMITTED);
    ASSERT_EQ(write("INSERT INTO " + table + " VALUES ('" + key + "', 7);").status_, ClientResponseStatus::COMMITTED);
    auto found = read("SELECT n FROM " + table + " WHERE id='" + key + "';");
    ASSERT_EQ(found.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(found.payload_).rows_, (std::vector<std::vector<std::string>>{{"7"}}));
    const auto predicate = " WHERE id='" + std::string(5000, 'z') + "';";
    auto missing = read("SELECT n FROM " + table + predicate);
    ASSERT_EQ(missing.status_, ClientResponseStatus::OK);
    EXPECT_TRUE(ClientQueryResultCodec::Decode(missing.payload_).rows_.empty());
    const auto deletion = write("DELETE FROM " + table + predicate);
    const auto update = write("UPDATE " + table + " SET n=99" + predicate);
    EXPECT_EQ(deletion.status_, ClientResponseStatus::COMMITTED);
    EXPECT_EQ(update.status_, ClientResponseStatus::COMMITTED);
    // Oversized range bounds still select real rows; they must not use equality interception.
    const auto range = read("SELECT n FROM " + table + " WHERE id < '" + std::string(5000, 'z') + "';");
    ASSERT_EQ(range.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(range.payload_).rows_, (std::vector<std::vector<std::string>>{{"7"}}));
  }
  EXPECT_EQ(write("CREATE TABLE too_wide(id varchar(120) PRIMARY KEY);").status_,
            ClientResponseStatus::DURABLE_REJECTED);
  for (const auto &type : {std::string("int"), std::string("bigint")}) {
    const auto table = "range_" + type;
    ASSERT_EQ(write("CREATE TABLE " + table + "(id " + type + " PRIMARY KEY);").status_,
              ClientResponseStatus::COMMITTED);
    ASSERT_EQ(write("INSERT INTO " + table + " VALUES (1), (2), (3);").status_, ClientResponseStatus::COMMITTED);
    const auto range = read("SELECT id FROM " + table + " WHERE id >= 2 AND id < 3;");
    ASSERT_EQ(range.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(range.payload_).rows_, (std::vector<std::vector<std::string>>{{"2"}}));
  }
}

TEST(DistributedNodeTest, ReadSqlErrorsRejectWithoutPoisoningNode) {
  PolicyNodeCluster f;
  uint64_t request = 10;
  for (const auto *sql :
       {"SELECT 1 / 0;", "SELECT 1 + 'abc';", "SELECT 1 = 'abc';", "SELECT;", "SELECT CAST('abc' AS INT);",
        "SELECT 2147483647 + 1;", "SELECT CAST('wat' AS BOOLEAN);", "SELECT 1; SELECT 2;", "DELETE FROM absent;",
        "SELEC 1;", "SELECT * FROM absent;", "SELECT lower(1);"}) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(f.Send(ClientReadRequestV1{request++, ClientReadConsistency::LINEARIZABLE, sql}).status_,
              ClientResponseStatus::REJECTED);
    EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
    EXPECT_EQ(f.Send(ClientReadRequestV1{request++, ClientReadConsistency::LINEARIZABLE, "SELECT 1;"}).status_,
              ClientResponseStatus::OK);
  }
}

TEST(DistributedNodeTest, ReadBusyAndConfirmedCancellationAreUnavailableWithoutFatal) {
  const std::vector<std::exception_ptr> busy{
      std::make_exception_ptr(MetadataCommitBusy("held")), std::make_exception_ptr(ObjectIOBusy()),
      std::make_exception_ptr(ObjectReferenceError(ObjectReferenceErrorCode::Busy, "held")),
      std::make_exception_ptr(ObjectOwnershipQuotaBusy("quota"))};
  PolicyNodeCluster f;
  for (const auto &error : busy) {
    EXPECT_EQ(DistributedNodeTestPeer::ReadFailure(*f.node_, error, false).status_, ClientResponseStatus::UNAVAILABLE);
    EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
  }
  for (const auto &error : {std::make_exception_ptr(ObjectRetryCancelled()),
                            std::make_exception_ptr(MetadataError(MetadataErrorCode::NotReady, "stopped"))}) {
    EXPECT_EQ(DistributedNodeTestPeer::ReadFailure(*f.node_, error, true).status_, ClientResponseStatus::UNAVAILABLE);
    EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
  }
  f.node_->Stop();
  f.node_->Start();
  EXPECT_FALSE(DistributedNodeTestPeer::Stopping(*f.node_));
  f.AwaitLeader();
  EXPECT_EQ(f.Send(ClientReadRequestV1{20, ClientReadConsistency::LINEARIZABLE, "SELECT 1;"}).status_,
            ClientResponseStatus::OK);
  EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
  // Start must clear the stopping flag: an unsolicited cancellation is fatal.
  EXPECT_EQ(
      DistributedNodeTestPeer::ReadFailure(*f.node_, std::make_exception_ptr(ObjectRetryCancelled()), false).status_,
      ClientResponseStatus::UNAVAILABLE);
  EXPECT_TRUE(DistributedNodeTestPeer::Fatal(*f.node_));
}

TEST(DistributedNodeTest, ReadStorageInternalAndUnconfirmedCancellationLatchFatal) {
  for (const auto &error :
       {std::make_exception_ptr(std::runtime_error("read IO failed")),
        std::make_exception_ptr(MetadataError(MetadataErrorCode::Corrupt, "corrupt")),
        std::make_exception_ptr(MetadataError(MetadataErrorCode::NotReady, "unexpected stop")),
        std::make_exception_ptr(MetadataError(MetadataErrorCode::ResourceUnavailable, "space", true)),
        std::make_exception_ptr(Exception(ExceptionType::OUT_OF_MEMORY, "oom", false)),
        std::make_exception_ptr(Exception("untyped engine failure", false))}) {
    PolicyNodeCluster f;
    EXPECT_EQ(DistributedNodeTestPeer::ReadFailure(*f.node_, error, false).status_, ClientResponseStatus::UNAVAILABLE);
    EXPECT_TRUE(DistributedNodeTestPeer::Fatal(*f.node_));
    EXPECT_EQ(f.Send(ClientStatusRequestV1{2}).status_, ClientResponseStatus::UNAVAILABLE);
  }
}

TEST(DistributedNodeTest, BatchValidationRejectsOnlyFailedMemberAndReleasesAllClaims) {
  for (const bool window : {false, true}) {
    SCOPED_TRACE(window);
    PolicyNodeCluster f;
    ASSERT_EQ(f.Send(ClientWriteRequestV1{999, 1, "CREATE TABLE isolated(id int PRIMARY KEY);"}).status_,
              ClientResponseStatus::COMMITTED);
    for (uint64_t n = 0; n < 3; ++n)
      ASSERT_EQ(f.Send(ClientWriteRequestV1{100 + n, 1, "INSERT INTO isolated VALUES (" + std::to_string(n + 1) + ");",
                                            window})
                    .status_,
                ClientResponseStatus::COMMITTED);
    const auto writes = DistributedNodeTestPeer::StageBatch(*f.node_, window);
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (size_t n = 0; n < writes.size(); ++n) {
      std::optional<ClientResponseV1> response;
      while (!(response = DistributedNodeTestPeer::Response(*f.node_, writes[n])) &&
             std::chrono::steady_clock::now() < end && !DistributedNodeTestPeer::Fatal(*f.node_))
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      ASSERT_TRUE(response) << "write " << n;
      EXPECT_EQ(response->status_,
                n == 1 ? (window ? ClientResponseStatus::DURABLE_REJECTED : ClientResponseStatus::REJECTED)
                       : ClientResponseStatus::COMMITTED);
      if (window && n == 1) {
        const auto receipt = WriteResponseCodec::Decode(response->payload_);
        EXPECT_EQ(receipt.status_, WriteStatus::REJECTED);
        EXPECT_EQ(f.Send(ClientWriteRequestV1{101, 2, "INSERT INTO isolated VALUES (12);", true}).payload_,
                  response->payload_);
      }
    }
    EXPECT_TRUE(DistributedNodeTestPeer::ClaimsEmpty(*f.node_));
    for (const auto &write : writes) EXPECT_FALSE(DistributedNodeTestPeer::Claimed(*f.node_, write));
    EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
    const auto rows = f.Send(
        ClientReadRequestV1{901, ClientReadConsistency::LINEARIZABLE, "SELECT id FROM isolated WHERE id >= 11;"});
    ASSERT_EQ(rows.status_, ClientResponseStatus::OK);
    EXPECT_EQ(ClientQueryResultCodec::Decode(rows.payload_).rows_, (std::vector<std::vector<std::string>>{{"13"}}));
    // A following request also proves the rejected session/key owner was released.
    EXPECT_EQ(f.Send(ClientWriteRequestV1{101, window ? 3U : 2U, "INSERT INTO isolated VALUES (12);", window}).status_,
              ClientResponseStatus::COMMITTED);
  }
}

TEST(DistributedNodeTest, CorruptProposalIsFatalForBothWindowAndLegacyWrites) {
  for (const bool window : {false, true}) {
    PolicyNodeCluster f;
    ASSERT_EQ(f.Send(ClientWriteRequestV1{999, 1, "CREATE TABLE isolated(id int PRIMARY KEY);"}).status_,
              ClientResponseStatus::COMMITTED);
    for (uint64_t n = 0; n < 3; ++n)
      ASSERT_EQ(f.Send(ClientWriteRequestV1{100 + n, 1, "INSERT INTO isolated VALUES (" + std::to_string(n + 1) + ");",
                                            window})
                    .status_,
                ClientResponseStatus::COMMITTED);
    auto writes = DistributedNodeTestPeer::StageBatch(*f.node_, window, true);
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!DistributedNodeTestPeer::Fatal(*f.node_) && std::chrono::steady_clock::now() < end)
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    EXPECT_TRUE(DistributedNodeTestPeer::Fatal(*f.node_));
    for (const auto &write : writes) EXPECT_FALSE(DistributedNodeTestPeer::Response(*f.node_, write));
    EXPECT_EQ(f.Send(ClientStatusRequestV1{3}).status_, ClientResponseStatus::UNAVAILABLE);
    f.node_->Stop();
    EXPECT_TRUE(DistributedNodeTestPeer::ClaimsEmpty(*f.node_));
  }
}

TEST(DistributedNodeTest, MalformedClientFrameClosesOnlyConnection) {
  PolicyNodeCluster f;
  const auto endpoint = f.node_->ClientEndpoint();
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  ASSERT_GE(fd, 0);
  struct CloseSocket {
    int fd_;
    ~CloseSocket() { close(fd_); }
  } cleanup{fd};
  timeval timeout{2, 0};
  ASSERT_EQ(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)), 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = htons(endpoint.port_);
  ASSERT_EQ(connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address)), 0);
  auto bytes = ClientProtocolCodec::EncodeRequest(ClientStatusRequestV1{1});
  bytes.back() ^= std::byte{1};
  ASSERT_EQ(send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL), static_cast<ssize_t>(bytes.size()));
  char byte;
  EXPECT_EQ(recv(fd, &byte, 1, 0), 0);
  EXPECT_FALSE(DistributedNodeTestPeer::Fatal(*f.node_));
  EXPECT_EQ(f.Send(ClientStatusRequestV1{2}).status_, ClientResponseStatus::OK);
}

TEST(DistributedNodeTest, ClientResponseEncodingInvariantLatchesFatal) {
  PolicyNodeCluster f;
  DistributedNodeTestPeer::InvalidResponse(*f.node_);
  EXPECT_THROW(f.Send(ClientStatusRequestV1{2}), std::exception);
  EXPECT_TRUE(DistributedNodeTestPeer::Fatal(*f.node_));
}

TEST(DistributedNodeTest, InternalPrepareFailureNeverBecomesAClientRejection) {
  for (const bool window : {false, true}) {
    PolicyNodeCluster f;
    const auto write = DistributedNodeTestPeer::StagePrepareFailure(*f.node_, window);
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!DistributedNodeTestPeer::Fatal(*f.node_) && std::chrono::steady_clock::now() < end)
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    EXPECT_TRUE(DistributedNodeTestPeer::Fatal(*f.node_));
    EXPECT_FALSE(DistributedNodeTestPeer::Response(*f.node_, write));
    EXPECT_EQ(f.Send(ClientStatusRequestV1{3}).status_, ClientResponseStatus::UNAVAILABLE);
    f.node_->Stop();
    EXPECT_TRUE(DistributedNodeTestPeer::ClaimsEmpty(*f.node_));
  }
}

TEST(DistributedNodeTest, CleanStopLeavesHasFatalErrorFalse) {
  PolicyNodeCluster f;
  EXPECT_FALSE(f.node_->HasFatalError());
  EXPECT_EQ(f.Send(ClientStatusRequestV1{1}).status_, ClientResponseStatus::OK);
  f.node_->Stop();
  EXPECT_FALSE(f.node_->HasFatalError());
}

}  // namespace bustub
