// Opt-in bounded samples for the closed-loop P3 write client.
#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <mutex>

#include "distributed/node_diagnostic.h"
#include "distributed/p3_diagnostic_selection.h"
#include "raft/diagnostic_timings.h"

namespace bustub {

struct NodeWriteSample {
  uint64_t client_, request_, accepted_;
  uint64_t prepare_start_{0}, prepare_end_{0};
  uint64_t index_{0}, entry_term_{0}, proposed_{0};
  // These are first observations by the serialized owner, not worker timing.
  uint64_t durable_seen_{0}, commit_seen_{0}, apply_seen_{0}, publish_seen_{0};
  uint64_t reply_ready_{0}, sampled_{0};
  const char *stage_{"accepted"};
  RaftEntryTimings timings_{};
};

class NodePerformanceDiagnostic {
 public:
  static auto Now() noexcept -> uint64_t { return DiagnosticMonotonicNs(); }

  void Observe(const NodeWriteSample &sample, const char *snapshot_phase) {
    std::lock_guard lock(mutex_);
    inflight_ = sample;
    snapshot_phase_ = snapshot_phase;
  }

  void Complete(const NodeWriteSample &sample, bool committed_response) {
    std::lock_guard lock(mutex_);
    inflight_ = {};
    if (!committed_response) return;
    if (early_count_ < early_.size()) early_[early_count_++] = sample;
    recent_[next_recent_++ % recent_.size()] = sample;
  }

  auto Dump(int fd, uint64_t node, const P3DiagnosticSelection &selected,
            const RaftDiagnosticTimings *live_timings = nullptr,
            const char *snapshot_phase = "none", uint64_t snapshot_index = 0,
            const char *checkpoint_phase = "none", uint64_t checkpoint_index = 0) -> bool {
    if (!selected.Ready()) return false;
    {
      std::lock_guard lock(mutex_);
      if (dumped_) return true;
      dumped_ = true;
      for (size_t i = 0; i < normal_.size(); ++i) normal_[i] = Find(node, selected.client_, selected.normal_[i]);
      for (size_t i = 0; i < slow_.size(); ++i) slow_[i] = Find(node, selected.client_, selected.slow_[i]);
      // The node's write map has one ActiveWrite per client/request. This
      // cache is the logical write on this node, not a specific bridge attempt.
      if (selected.in_flight_ != 0 && inflight_.client_ == selected.client_ &&
          inflight_.request_ == selected.in_flight_) {
        frozen_inflight_ = inflight_;
      }
      frozen_snapshot_phase_ = snapshot_phase_;
    }
    if (live_timings && frozen_inflight_.index_ != 0) {
      frozen_inflight_.timings_ = live_timings->CopyRecorded(frozen_inflight_.index_, frozen_inflight_.entry_term_);
    }
    writer_.Clear();
    writer_.Literal("{\"node\":"); writer_.Number(node);
    Field(",\"client_id\":", selected.client_);
    Field(",\"dump_monotonic_ns\":", Now());
    writer_.Literal(",\"snapshot_phase_at_last_sample\":"); writer_.String(frozen_snapshot_phase_);
    writer_.Literal(",\"snapshot_phase\":"); writer_.String(snapshot_phase);
    writer_.Literal(",\"snapshot_index\":"); writer_.Number(snapshot_index);
    writer_.Literal(",\"checkpoint_phase\":"); writer_.String(checkpoint_phase);
    writer_.Literal(",\"checkpoint_index\":"); writer_.Number(checkpoint_index);
    writer_.Literal(",\"writeback_backlog\":null,\"normal\":[");
    WriteSelection(selected.normal_, normal_);
    writer_.Literal("],\"recent_slow\":[");
    WriteSelection(selected.slow_, slow_);
    writer_.Literal("],\"last_observed_inflight\":");
    if (frozen_inflight_.accepted_ != 0) {
      writer_.Literal("{\"scope\":\"logical_write\",\"node_id\":"); writer_.Number(node);
      Field(",\"client\":", frozen_inflight_.client_);
      Field(",\"request\":", frozen_inflight_.request_);
      Field(",\"accepted_ns\":", frozen_inflight_.accepted_);
      Field(",\"observed_at_ns\":", frozen_inflight_.sampled_);
      Field(",\"first_prepare_start_ns\":", frozen_inflight_.prepare_start_);
      Field(",\"first_prepare_end_ns\":", frozen_inflight_.prepare_end_);
      writer_.Literal(",\"stage\":"); writer_.String(frozen_inflight_.stage_);
      WriteTimings(frozen_inflight_.timings_);
      writer_.Literal("}");
    } else {
      WriteSelected(selected.in_flight_, {});
    }
    writer_.Literal("}\n");
    if (writer_.Write(fd) != 0) {
      constexpr char failed[] = "P3_PERFORMANCE_DIAGNOSTIC_EXPORT_FAILED\n";
      static_cast<void>(write(STDERR_FILENO, failed, sizeof(failed) - 1));
    }
    return true;
  }

 private:
  // History is in-memory and bounded independently of throughput/duration.
  // An evicted bridge-selected identity is reported missing, never substituted.
  auto Find(uint64_t node, uint64_t client, const P3DiagnosticRequest &wanted) const -> NodeWriteSample {
    if (wanted.node_ != node || wanted.index_ == 0 || wanted.term_ == 0 || wanted.request_ == 0) return {};
    NodeWriteSample found{};
    const auto match = [&](const NodeWriteSample &sample) {
      return sample.client_ == client && sample.request_ == wanted.request_ &&
             sample.index_ == wanted.index_ && sample.entry_term_ == wanted.term_;
    };
    const auto count = std::min(next_recent_, recent_.size());
    for (size_t offset = 1; offset <= count; ++offset) {
      const auto &sample = recent_[(next_recent_ - offset) % recent_.size()];
      if (match(sample)) {
        if (found.accepted_ != 0 && found.accepted_ != sample.accepted_) return {};
        found = sample;
      }
    }
    for (size_t i = 0; i < early_count_; ++i) {
      const auto &sample = early_[i];
      if (match(sample)) {
        // The same stored sample may appear in both the early and recent rings.
        if (found.accepted_ != 0 && found.accepted_ != sample.accepted_) return {};
        found = sample;
      }
    }
    return found;
  }

  template <size_t N>
  void WriteSelection(const std::array<P3DiagnosticRequest, N> &ids, const std::array<NodeWriteSample, N> &samples) {
    bool comma = false;
    for (size_t i = 0; i < N; ++i) {
      if (!ids[i].request_) continue;
      if (comma) writer_.Literal(",");
      WriteSelected(ids[i].request_, samples[i]);
      comma = true;
    }
  }

  void WriteSelected(uint64_t id, const NodeWriteSample &sample) {
    if (id == 0) {
      writer_.Literal("null");
      return;
    }
    if (sample.accepted_ == 0) {
      writer_.Literal("{\"request\":"); writer_.Number(id);
      writer_.Literal(",\"server_sample\":null}");
      return;
    }
    WriteSample(sample);
  }

  void Field(const char *key, uint64_t value) {
    writer_.Literal(key);
    if (value != 0) writer_.Number(value);
    else writer_.Literal("null");
  }

  void WriteTiming(const char *key, const RaftApiTiming &timing) {
    writer_.Literal(key);
    if (timing.begin_ == 0) {
      writer_.Literal("null");
      return;
    }
    writer_.Literal("{\"first_index\":"); writer_.Number(timing.first_);
    Field(",\"last_index\":", timing.last_);
    Field(",\"term\":", timing.term_);
    Field(",\"begin_ns\":", timing.begin_);
    Field(",\"end_ns\":", timing.end_);
    writer_.Literal("}");
  }

  void WriteTimings(const RaftEntryTimings &timings) {
    WriteTiming(",\"local_append_api_batch\":", timings.append_);
    WriteTiming(",\"state_machine_apply_api\":", timings.apply_);
    writer_.Literal(",\"quorum_wait_ns\":null");
  }

  void WriteSample(const NodeWriteSample &sample) {
    writer_.Literal("{\"client\":"); writer_.Number(sample.client_);
    Field(",\"request\":", sample.request_);
    Field(",\"accepted_ns\":", sample.accepted_);
    Field(",\"first_prepare_start_ns\":", sample.prepare_start_);
    Field(",\"first_prepare_end_ns\":", sample.prepare_end_);
    Field(",\"entry_index\":", sample.index_);
    Field(",\"entry_term\":", sample.entry_term_);
    Field(",\"proposed_seen_ns\":", sample.proposed_);
    Field(",\"durable_seen_ns\":", sample.durable_seen_);
    Field(",\"commit_seen_ns\":", sample.commit_seen_);
    Field(",\"apply_seen_ns\":", sample.apply_seen_);
    Field(",\"publish_seen_ns\":", sample.publish_seen_);
    Field(",\"reply_ready_ns\":", sample.reply_ready_);
    Field(",\"sample_ns\":", sample.sampled_);
    writer_.Literal(",\"stage\":"); writer_.String(sample.stage_);
    WriteTimings(sample.timings_);
    writer_.Literal("}");
  }

  std::mutex mutex_;
  bool dumped_{false};
  std::array<NodeWriteSample, 16> early_{};
  std::array<NodeWriteSample, 128> recent_{};
  size_t early_count_{0}, next_recent_{0};
  NodeWriteSample inflight_{};
  const char *snapshot_phase_{"unknown"};
  std::array<NodeWriteSample, P3DiagnosticSelection::NORMAL> normal_{};
  std::array<NodeWriteSample, P3DiagnosticSelection::SLOW> slow_{};
  NodeWriteSample frozen_inflight_{};
  const char *frozen_snapshot_phase_{"unknown"};
  FixedDiagnosticWriter writer_;
};

}  // namespace bustub
