#pragma once

#include <chrono>
#include <thread>
#include "raft/raft_node.h"

namespace bustub {
// Existing deterministic schedules advance only after local work completes.
// Real asynchronous progress is checked separately through the unwrapped node.
class SynchronousTestNode : public RaftNode {
 public:
  using RaftNode::RaftNode;
  void AwaitIdle() {
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (Busy()) {
      Poll();
      if (std::chrono::steady_clock::now() >= end) throw std::runtime_error("protocol work did not complete");
      if (Busy()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  void Tick(uint64_t now) {
    RaftNode::Tick(now);
    AwaitIdle();
  }
  void Receive(NodeId from, const RaftMessage &message) {
    RaftNode::Receive(from, message);
    AwaitIdle();
  }
  auto Propose(EntryType type, std::vector<std::byte> payload) -> std::optional<uint64_t> {
    uint64_t attempt = 0;
    const auto result = RaftNode::Propose(type, std::move(payload), &attempt);
    AwaitIdle();
    if (result)
      if (auto outcome = TakeProposalResult(attempt, 0); outcome && outcome->error_)
        std::rethrow_exception(outcome->error_);
    return result;
  }
  auto StartReadIndex(uint64_t context) -> bool {
    const auto result = RaftNode::StartReadIndex(context);
    AwaitIdle();
    return result;
  }
  auto CreateSnapshot() -> RaftSnapshot {
    if (!RaftNode::CreateSnapshot()) throw std::runtime_error("snapshot admission unexpectedly full");
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    do {
      AwaitIdle();
      Poll();
      if (std::chrono::steady_clock::now() >= end) throw std::runtime_error("snapshot work did not complete");
      if (SnapshotInProgress()) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (SnapshotInProgress() || Busy());
    return *LatestSnapshot();
  }
};
}  // namespace bustub
