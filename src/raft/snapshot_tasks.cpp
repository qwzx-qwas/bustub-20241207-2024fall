#include "snapshot_tasks.h"

#include <stdexcept>
#include <utility>

#include "lz4.h"
#include "raft/snapshot_store.h"

namespace bustub {

SnapshotTasks::SnapshotTasks(std::shared_ptr<ResourceBudget> memory)
    : memory_(ResourceAccount::Create(memory)), tasks_(2, 5, std::move(memory), {}, 1) {}
auto SnapshotTasks::Reserve() -> std::shared_ptr<ResourceCharge> {
  // The wire protocol caps one block at 64 KiB. Own the original/read block,
  // LZ4's worst-case output, and one protocol handoff copy. This reservation
  // remains with the result until its final ACK/cancel, including future storage.
  constexpr size_t block = 64U * 1024U;
  const auto bytes = 2 * block + static_cast<size_t>(LZ4_compressBound(block));
  if (!memory_->Reserve(bytes, false)) return {};
  ResourceCharge charge(memory_, bytes, false);
  return std::make_shared<ResourceCharge>(std::move(charge));
}
auto SnapshotTasks::Submit(std::function<InstallSnapshotRequest()> work) -> Future {
  auto charge = Reserve();
  if (!charge) return {};
  return Enqueue(std::move(charge), std::move(work));
}
auto SnapshotTasks::Decode(const InstallSnapshotRequest &request) -> Future {
  if (request.data_.size() > 64U * 1024U) throw std::runtime_error("snapshot input exceeded block limit");
  auto charge = Reserve();
  if (!charge) return {};
  // Reserve before copying the incoming body, rather than copying a lambda
  // argument before discovering the worker/byte budget is full.
  return Enqueue(std::move(charge), [decoded = InstallSnapshotRequest(request)]() mutable {
    DecompressSnapshotChunk(&decoded);
    return std::move(decoded);
  });
}
auto SnapshotTasks::Enqueue(std::shared_ptr<ResourceCharge> charge, std::function<InstallSnapshotRequest()> work)
    -> Future {
  return tasks_.Submit(0, false, [charge = std::move(charge), work = std::move(work)] {
    auto result = work();
    return Result(new InstallSnapshotRequest(std::move(result)), [charge](InstallSnapshotRequest *p) { delete p; });
  });
}

void CompressSnapshotChunk(InstallSnapshotRequest *request, uint64_t session) {
  if (request->reuse_ || request->data_.size() < 4096) return;
  if (request->data_.size() > 64U * 1024U) throw std::runtime_error("snapshot source exceeded block limit");
  const auto size = static_cast<int>(request->data_.size());
  std::vector<std::byte> encoded(LZ4_compressBound(size));
  const auto written = LZ4_compress_default(reinterpret_cast<const char *>(request->data_.data()),
                                            reinterpret_cast<char *>(encoded.data()), size, encoded.size());
  if (written == 0) throw std::runtime_error("snapshot LZ4 encoding failed");
  // Charge codec, raw length, session and the full transfer's delta-session field.
  constexpr size_t overhead = 1 + 4 + 8 + 8;
  if (static_cast<size_t>(written) + overhead > request->data_.size() - request->data_.size() / 8) return;
  encoded.resize(written);
  request->raw_size_ = size;
  request->encoding_ = SnapshotEncoding::Lz4;
  request->encoding_session_ = session;
  request->data_ = std::move(encoded);
}
void DecompressSnapshotChunk(InstallSnapshotRequest *request) {
  // Bound uncompressed size BEFORE allocating so a hostile header triggers
  // SnapshotProtocolError instead of std::bad_alloc.
  if (request->encoding_ != SnapshotEncoding::Lz4 || request->raw_size_ == 0 || request->raw_size_ > 64U * 1024U ||
      request->data_.empty() || request->data_.size() > 64U * 1024U)
    throw SnapshotProtocolError("invalid compressed snapshot block");
  std::vector<std::byte> decoded(request->raw_size_);
  const auto written =
      LZ4_decompress_safe(reinterpret_cast<const char *>(request->data_.data()),
                          reinterpret_cast<char *>(decoded.data()), request->data_.size(), decoded.size());
  if (written != static_cast<int>(request->raw_size_)) throw SnapshotProtocolError("damaged snapshot LZ4 block");
  request->data_ = std::move(decoded);
  request->encoding_ = SnapshotEncoding::Raw;
  request->raw_size_ = 0;
  request->encoding_session_ = 0;
}

}  // namespace bustub
