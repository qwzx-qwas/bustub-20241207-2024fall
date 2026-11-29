/** Test-only fault shim, loaded only by the targeted fatal-diagnostic smoke. */
#include <dlfcn.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <stdexcept>

#include "storage/disk/metadata_engine.h"

extern "C" auto pwrite(int fd, const void *data, size_t size, off_t offset) -> ssize_t {
  using Pwrite = ssize_t (*)(int, const void *, size_t, off_t);
  static const auto real = reinterpret_cast<Pwrite>(dlsym(RTLD_NEXT, "pwrite"));
  // Matches the unmodified node-storage.example.conf used by the smoke.
  if (offset >= 2097152 && offset < 169869312) {
    const auto *root = std::getenv("BUSTUB_FATAL_SMOKE_DEVICES");
    char proc[64];
    std::snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    char device[4096]{};
    const auto length = readlink(proc, device, sizeof(device) - 1);
    if (root != nullptr && length > 0) {
      const auto root_len = std::strlen(root);
      if (size_t(length) > root_len && std::strncmp(device, root, root_len) == 0 && device[root_len] == '/' &&
          std::strlen(device + root_len) == std::strlen("/node-1.device") &&
          std::strncmp(device + root_len, "/node-", 6) == 0 &&
          std::strcmp(device + root_len + 7, ".device") == 0) {
        char ready[4160], fired[4160];
        const auto *kind = offset < 35651584 ? "handled" : "fatal";
        std::snprintf(ready, sizeof(ready), "%s.%s", device, kind);
        std::snprintf(fired, sizeof(fired), "%s.fired", ready);
        // Only the writer whose rename succeeds throws, even with multiple IO workers.
        if (rename(ready, fired) == 0) {
          constexpr auto message = "metadata bodies held by dirty versions or readers";
          if (offset < 35651584) {
            throw bustub::MetadataCommitBusy(
                message, {bustub::MetadataImageOrigin::ColdRead, false, 512, 512, 791, 1, 2, 3, 4, true});
          }
          const auto code = std::fopen(fired, "r");
          const auto separate_type = code != nullptr && std::fgetc(code) == '2';
          if (code != nullptr) std::fclose(code);
          if (separate_type) throw std::logic_error("fatal smoke: independent second node");
          throw bustub::MetadataCommitBusy(
              message, {bustub::MetadataImageOrigin::PreserveOld, true, 511, 512, 792, 5, 6, 7, 8, true});
        }
      }
    }
  }
  return real(fd, data, size, offset);
}

#ifdef BUSTUB_FATAL_ALLOC_PROBE
// Standalone recorder contract, built only for this WSL/glibc smoke. Interpose
// allocator entry points across the executable and dynamic C++ library.
#include <fcntl.h>

#include "distributed/node_diagnostic.h"
#include "distributed/node_performance_diagnostic.h"
#include "p3_turnover.h"

namespace {
thread_local bool reject_allocation = false;
void CheckAllocation() noexcept {
  if (reject_allocation) _exit(71);
}
}  // namespace

extern "C" {
void *__libc_malloc(size_t) noexcept;
void *__libc_calloc(size_t, size_t) noexcept;
void *__libc_realloc(void *, size_t) noexcept;
void *__libc_memalign(size_t, size_t) noexcept;

void *malloc(size_t size) noexcept {
  CheckAllocation();
  return __libc_malloc(size);
}
void *calloc(size_t count, size_t size) noexcept {
  CheckAllocation();
  return __libc_calloc(count, size);
}
void *realloc(void *address, size_t size) noexcept {
  CheckAllocation();
  return __libc_realloc(address, size);
}
void *aligned_alloc(size_t alignment, size_t size) noexcept {
  CheckAllocation();
  return __libc_memalign(alignment, size);
}
}

auto main() -> int {
  int record[2], perf[2], server[2];
  if (pipe(record) != 0 || pipe(perf) != 0 || pipe(server) != 0) return 1;
  p3_diagnostic::Turnover turnover(perf[1]);
  constexpr auto SEC = p3_diagnostic::Turnover::SEC;
  const int full = open("/dev/full", O_WRONLY | O_CLOEXEC);
  if (full < 0) return 2;
  bustub::NodeFatalDiagnostic first, second;
  bustub::NodePerformanceDiagnostic node_performance;
  bustub::RaftDiagnosticTimings timings;
  bustub::P3DiagnosticSelection selection{};
  selection.client_ = 100;
  selection.normal_[0] = {7, 1, 9, 3};
  bustub::NodeWriteSample sample{};
  sample.client_ = 100; sample.request_ = 7; sample.accepted_ = 1;
  sample.index_ = 9; sample.entry_term_ = 3; sample.reply_ready_ = 10;
  selection.Publish();
  const bustub::MetadataCommitBusy pressure(
      "fixed test payload", {bustub::MetadataImageOrigin::PreserveOld, true, 511, 512, 792, 5, 6, 7, 8, true});
  const std::logic_error other("different later fatal");
  reject_allocation = true;
  first.Record(record[1], 1, 2, 3, 3, 3, "record test", &pressure);
  first.Record(record[1], 1, 2, 3, 3, 3, "duplicate", &other);
  second.Record(full, 2, 2, 3, 3, 3, "write failure", nullptr);
  second.Record(record[1], 2, 2, 3, 3, 3, "duplicate", &other);
  turnover.Active(SEC);
  turnover.Accept(2 * SEC, 1, 1);
  turnover.Dequeue(2 * SEC + 100, 1);
  turnover.Tick(7 * SEC);
  turnover.Tick(8 * SEC);
  const auto append = timings.Begin(bustub::RaftDiagnosticTimings::Api::Append, 9, 9, 3);
  timings.End(bustub::RaftDiagnosticTimings::Api::Append, append);
  const auto apply = timings.Begin(bustub::RaftDiagnosticTimings::Api::Apply, 9, 9, 3);
  timings.End(bustub::RaftDiagnosticTimings::Api::Apply, apply);
  sample.timings_ = timings.CopyRecorded(9, 3);
  node_performance.Complete(sample, true);
  node_performance.Dump(server[1], 1, selection);
  node_performance.Dump(server[1], 1, selection);
  first.Flush(record[1]);
  first.Flush(record[1]);
  second.Flush(full);
  second.Flush(record[1]);
  reject_allocation = false;
  close(server[1]);
  char server_evidence[4096]{};
  const auto server_size = read(server[0], server_evidence, sizeof(server_evidence) - 1);
  close(server[0]);
  if (server_size <= 0 || !std::strstr(server_evidence, "\"entry_index\":9") ||
      std::strchr(server_evidence, '\n') != server_evidence + server_size - 1) return 5;
  close(perf[1]);
  char turnover_evidence[2048]{};
  const auto perf_size = read(perf[0], turnover_evidence, sizeof(turnover_evidence) - 1);
  close(perf[0]);
  close(record[1]);
  close(full);
  char evidence[2048]{};
  const auto size = read(record[0], evidence, sizeof(evidence) - 1);
  close(record[0]);
  if (perf_size <= 0 || std::strncmp(turnover_evidence, "{\"trigger\":\"in_flight_5s\"", 25) != 0 ||
      std::strchr(turnover_evidence, '\n') != turnover_evidence + perf_size - 1) return 4;
  if (size <= 0 || !first.Recorded() || first.IOError() || !second.Recorded() || second.IOError() != ENOSPC ||
      !std::strstr(evidence, "fixed test payload") || !std::strstr(evidence, "preserve_old") ||
      std::strstr(evidence, "duplicate") || std::strstr(evidence, "different later fatal")) return 3;
  return 0;
}
#endif
