#include "buffer/page_storage.h"
#include <algorithm>
#include <cstring>
#include <mutex>
#include <set>
#include <thread>
#include "common/byte_codec.h"
#include "storage/disk/disk_manager.h"
#include "storage/disk/node_storage.h"
#include "storage/disk/resource_budget.h"

namespace bustub {
namespace {
template <typename F>
auto RetryAdmission(NodeStorage &storage, F &&work, const std::atomic<bool> *cancelled = nullptr) -> decltype(work()) {
  for (;;) {
    if (cancelled && cancelled->load()) throw ObjectRetryCancelled();
    try {
      return work();
    } catch (const MetadataCommitBusy &) {
      storage.WaitForRetry(cancelled);
    } catch (const ObjectIOBusy &) {
      storage.WaitForRetry(cancelled);
    } catch (const MetadataViewConflict &) {
      storage.WaitForRetry(cancelled);
    }
  }
}
void Durable(const JournalResult &r) {
  if (r.outcome_ != JournalOutcome::Durable) {
    if (r.error_) {
      std::rethrow_exception(r.error_);
    }
    throw std::runtime_error("page transaction did not durably publish");
  }
}
void Submit(NodeStorage &storage, ObjectTransaction &tx, const std::atomic<bool> *cancelled = nullptr) {
  for (;;) {
    if (cancelled && cancelled->load()) throw ObjectRetryCancelled();
    auto submitted = storage.SubmitObjects(tx);
    if (submitted.admission_ == IOAdmission::Accepted) {
      if (!cancelled) {
        submitted.ticket_->Wait();
      } else {
        while (!submitted.ticket_->WaitFor(std::chrono::milliseconds(1))) {
          if (cancelled->load()) submitted.ticket_->Cancel();
        }
      }
      Durable(submitted.ticket_->Result());
      return;  // release retained result capacity before the next batch
    }
    if (submitted.admission_ != IOAdmission::Full) {
      throw std::runtime_error("page transaction admission is stopped");
    }
    // Synchronous compatibility facade; decoupling Raft advancement from this
    // wait belongs to F35. No additional thread is created per page request.
    storage.WaitForRetry(cancelled);
  }
}
auto Descriptor(ObjectPageOptions options, uint64_t objects, std::optional<uint64_t> sealed = std::nullopt)
    -> std::vector<std::byte> {
  ByteWriter w;
  w.PutU32(sealed ? 2 : 1);
  w.PutU32(BUSTUB_PAGE_SIZE);
  w.PutU32(options.pages_per_object_);
  w.PutU64(objects);
  w.PutU64(options.registry_.space_);
  w.PutU64(options.registry_.number_);
  if (sealed) w.PutU64(*sealed);
  return w.Data();
}
}  // namespace

struct ObjectPageStorage::Impl {
  std::shared_ptr<NodeStorage> storage_;
  uint64_t space_;
  ObjectPageOptions options_;
  PageIOCapabilities caps_;
  std::mutex allocation_;
  uint64_t objects_{0};
  bool retired_{false};
  std::optional<uint64_t> sealed_;
  std::set<page_id_t> pending_pages_;
  Impl(std::shared_ptr<NodeStorage> storage, uint64_t space, ObjectPageOptions options)
      : storage_(std::move(storage)), space_(space), options_(options), caps_(storage_->PageIO()) {
    if (options.registry_.space_ == 0 || options.pages_per_object_ == 0 || caps_.max_batch_pages_ == 0 ||
        caps_.max_read_bytes_ < BUSTUB_PAGE_SIZE) {
      throw std::invalid_argument("page backend has no usable page capacity");
    }
  }
  auto Key(page_id_t page) const -> ObjectKey {
    return {space_, 1 + static_cast<uint64_t>(page) / options_.pages_per_object_};
  }
  auto Offset(page_id_t page) const -> uint64_t {
    return (page % options_.pages_per_object_) * uint64_t{BUSTUB_PAGE_SIZE};
  }
  void CheckPage(page_id_t page) const {
    if (storage_->Objects().Control({space_, 0}, uint64_t{static_cast<uint32_t>(page)} + 1)) {
      throw std::runtime_error("database page identity is retired");
    }
  }
  void Writable() const {
    if (sealed_ || retired_) throw std::runtime_error("page workspace is immutable or retired");
  }
  // allocation_ serializes workspace growth/retirement, never BufferPool's
  // residency or content locks. F14's ordinary background GC handles the bytes.
  void Reclaim(size_t limit) {
    while (limit-- != 0 && !pending_pages_.empty()) {
      const auto page = *pending_pages_.begin();
      ObjectTransaction tx;
      ObjectMutation unmap{ObjectOperation::Unmap, Key(page), Offset(page), ObjectSizeMode::Fixed, {}};
      unmap.length_ = BUSTUB_PAGE_SIZE;
      tx.objects_.push_back(std::move(unmap));
      tx.controls_.push_back(
          {{space_, 0}, uint64_t{static_cast<uint32_t>(page)} + 1, std::vector<std::byte>{std::byte{1}, std::byte{2}}});
      Submit(*storage_, tx);
      pending_pages_.erase(page);
    }
  }
};
ObjectPageStorage::ObjectPageStorage(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
ObjectPageStorage::~ObjectPageStorage() = default;
auto ObjectPageStorage::Create(std::shared_ptr<NodeStorage> storage, ObjectPageOptions options,
                               const std::atomic<bool> *cancelled)
    -> std::shared_ptr<ObjectPageStorage> {
  auto impl = std::make_unique<Impl>(storage, 0, options);  // validate before allocating identity
  auto creation = RetryAdmission(*storage, [&] { return storage->CreateObjectSpace(storage->Objects()); }, cancelled);
  Durable(creation.result_);  // Accepted results must never enter a retry catch.
  impl->space_ = *creation.space_;
  ObjectTransaction tx{{},
                       {{{impl->space_, 0}, 0, Descriptor(options, 0)},
                        {options.registry_, impl->space_, std::vector<std::byte>{std::byte{1}}}}};
  Submit(*storage, tx, cancelled);
  return std::shared_ptr<ObjectPageStorage>(new ObjectPageStorage(std::move(impl)));
}
auto ObjectPageStorage::Open(std::shared_ptr<NodeStorage> storage, uint64_t space, ObjectPageOptions options)
    -> std::shared_ptr<ObjectPageStorage> {
  auto impl = std::make_unique<Impl>(storage, space, options);
  auto record = storage->Objects().Control({space, 0}, 0);
  if (!record) {
    throw std::runtime_error("missing page workspace descriptor");
  }
  ByteReader r(*record);
  const auto format = r.ReadU32();
  if ((format != 1 && format != 2) || r.ReadU32() != BUSTUB_PAGE_SIZE || r.ReadU32() != options.pages_per_object_) {
    throw std::runtime_error("page workspace geometry mismatch");
  }
  impl->objects_ = r.ReadU64();
  if (r.ReadU64() != options.registry_.space_ || r.ReadU64() != options.registry_.number_) {
    throw std::runtime_error("page workspace registry mismatch");
  }
  if (format == 2) {
    impl->sealed_ = r.ReadU64();
    if (*impl->sealed_ > uint64_t{INT32_MAX} + 1 ||
        (*impl->sealed_ + options.pages_per_object_ - 1) / options.pages_per_object_ != impl->objects_) {
      throw std::runtime_error("invalid checkpoint page allocation boundary");
    }
  }
  if (!r.Empty()) {
    throw std::runtime_error("trailing workspace descriptor bytes");
  }
  uint64_t cursor = 1;
  for (;;) {
    const auto records = storage->Objects().Controls({space, 0}, cursor, 1);
    if (records.empty()) {
      break;
    }
    const auto &entry = records.front();
    if (entry.item_ > uint64_t{INT32_MAX} + 1 || entry.value_.size() != 2 || entry.value_[0] != std::byte{1} ||
        (entry.value_[1] != std::byte{1} && entry.value_[1] != std::byte{2})) {
      throw std::runtime_error("invalid retired page record");
    }
    if (entry.value_[1] == std::byte{1}) {
      impl->pending_pages_.insert(static_cast<page_id_t>(entry.item_ - 1));
    }
    cursor = entry.item_ + 1;
  }
  while (!impl->pending_pages_.empty()) {
    if (impl->sealed_) throw std::runtime_error("immutable page workspace contains unfinished retirement");
    impl->Reclaim(4);
  }
  return std::shared_ptr<ObjectPageStorage>(new ObjectPageStorage(std::move(impl)));
}
auto ObjectPageStorage::RetireStep(NodeStorage &storage, uint64_t space, const ObjectPageOptions &options,
                                   const std::atomic<bool> *cancelled) -> RetireResult {
  if (cancelled && cancelled->load()) return RetireResult::Yielded;
  ObjectTransaction tx;
  bool completed = false;
  try {
    // Drop the planning view before admission: it must not pin metadata needed
    // by this transaction. Only abandoned identities may enter this protocol.
    {
      const auto view = storage.Objects();
      if (const auto root = view.Control(options.registry_, 0)) {
        ByteReader r(*root);
        const auto active = r.ReadU64();
        if (active == 0 || !r.Empty()) throw std::runtime_error("invalid business checkpoint root");
        if (active == space) return RetireResult::ProtectedRoot;
      }
      const auto descriptor = view.Control({space, 0}, 0);
      if (!descriptor && !view.Control(options.registry_, space)) return RetireResult::Completed;
      uint64_t objects = 0;
      if (descriptor) {
        ByteReader r(*descriptor);
        const auto format = r.ReadU32();
        if ((format != 1 && format != 2) || r.ReadU32() != BUSTUB_PAGE_SIZE ||
            r.ReadU32() != options.pages_per_object_) throw std::runtime_error("page workspace geometry mismatch");
        objects = r.ReadU64();
        if (r.ReadU64() != options.registry_.space_ || r.ReadU64() != options.registry_.number_)
          throw std::runtime_error("page workspace registry mismatch");
        if (format == 2) r.ReadU64();  // Retirement need not reopen a partially trimmed sealed workspace.
        if (!r.Empty()) throw std::runtime_error("trailing workspace descriptor bytes");
      }
      auto trim = [&](ObjectKey key) {
        std::optional<ObjectInfo> info;
        try {
          info = view.Describe(key);
        } catch (const ObjectMappingError &e) {
          if (e.Code() != ObjectMappingErrorCode::NotFound) throw;
        }
        if (!info) return false;
        if (info->size_ != 0) {
          tx.objects_.push_back({ObjectOperation::Resize, key,
                                  view.PlanTailTrim(key, storage.PageIO().max_write_bytes_), info->mode_, {}});
        } else {
          tx.objects_.push_back({ObjectOperation::Remove, key, 0, info->mode_, {}});
        }
        return true;
      };
      if (trim({space, 0})) {
        // Manifest first; at most one bounded tail extent per invocation.
      } else if (objects != 0) {
        if (!trim({space, objects}) || tx.objects_.back().operation_ == ObjectOperation::Remove)
          tx.controls_.push_back({{space, 0}, 0, Descriptor(options, objects - 1)});
      } else {
        const auto pending = view.Controls({space, 0}, 1, 1);
        if (!pending.empty()) {
          // Page objects are already gone. Never unmap a pending page here.
          tx.controls_.push_back({{space, 0}, pending.front().item_, std::nullopt});
        } else {
          tx.controls_ = {{{space, 0}, 0, std::nullopt}, {options.registry_, space, std::nullopt}};
          completed = true;
        }
      }
    }
    if (cancelled && cancelled->load()) return RetireResult::Yielded;
    ProgressWork progress(true);
    auto submission = storage.SubmitObjects(tx);
    if (submission.admission_ != IOAdmission::Accepted) return RetireResult::Yielded;
    auto &ticket = *submission.ticket_;
    while (!ticket.WaitFor(std::chrono::milliseconds(1))) {
      if (cancelled && cancelled->load()) {
        ticket.Cancel();
        ticket.Wait();
        break;
      }
    }
    switch (ticket.Disposition()) {
      case ObjectTransactionDisposition::Durable:
        return completed ? RetireResult::Completed : RetireResult::Progressed;
      case ObjectTransactionDisposition::Yielded:
        return RetireResult::Yielded;
      case ObjectTransactionDisposition::SpaceUnavailable:
        return RetireResult::SpaceUnavailable;
      case ObjectTransactionDisposition::Failed:
      case ObjectTransactionDisposition::Indeterminate:
        if (const auto error = ticket.Result().error_) std::rethrow_exception(error);
        throw std::runtime_error("workspace retirement did not durably publish");
    }
  } catch (const MetadataCommitBusy &) {
    return RetireResult::Yielded;
  } catch (const ObjectIOBusy &) {
    return RetireResult::Yielded;
  }
  throw std::logic_error("unknown workspace retirement disposition");
}
void ObjectPageStorage::RetireAbandoned(std::shared_ptr<NodeStorage> storage, ObjectPageOptions options) {
  RetireAbandoned(std::move(storage), options, {});
}
void ObjectPageStorage::RetireAbandoned(std::shared_ptr<NodeStorage> storage, ObjectPageOptions options,
                                        const std::vector<uint64_t> &retained) {
  uint64_t cursor = 1;
  for (;;) {
    const auto entries = storage->Objects().Controls(options.registry_, cursor, 1);
    if (entries.empty()) {
      return;
    }
    const auto id = entries.front().item_;
    cursor = id + 1;
    if (std::find(retained.begin(), retained.end(), id) != retained.end()) continue;
    for (;;) {
      const auto result = RetireStep(*storage, id, options);
      if (result == RetireResult::Completed || result == RetireResult::ProtectedRoot) break;
      if (result != RetireResult::Progressed) storage->WaitForRetry();
    }
  }
}
auto ObjectPageStorage::Capture(uint64_t next_page, std::optional<std::vector<page_id_t>> pages) -> ObjectPageCapture {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  if (pages) std::sort(pages->begin(), pages->end());
  ObjectPageCapture capture(impl_->storage_->Objects(), impl_->space_, impl_->objects_, next_page, impl_->options_,
                            std::move(pages));
  for (uint64_t n = 1; n <= impl_->objects_; ++n) {
    const auto begin = (n - 1) * impl_->options_.pages_per_object_;
    if (capture.pages_) {
      const auto found = std::lower_bound(capture.pages_->begin(), capture.pages_->end(), begin);
      if (found == capture.pages_->end() ||
          uint64_t{static_cast<uint32_t>(*found)} >= begin + impl_->options_.pages_per_object_)
        continue;
    }
    const ObjectKey key{impl_->space_, n};
    const auto size = capture.view_.Describe(key).size_;
    const auto ranges = capture.view_.Resolve(key, 0, size);
    if (ranges.complete_ && std::none_of(ranges.spans_.begin(), ranges.spans_.end(),
                                         [](const auto &span) { return span.data_.has_value(); }))
      continue;
    capture.leases_.push_back(impl_->storage_->ProtectObject(capture.view_, key, 0, size));
  }
  return capture;
}
auto ObjectPageStorage::Clone(std::shared_ptr<NodeStorage> storage, const ObjectPageCapture &capture,
                              const std::atomic<bool> *cancelled, std::function<void(uint64_t)> on_abandoned)
    -> std::shared_ptr<ObjectPageStorage> {
  auto result = Create(storage, capture.options_, cancelled);
  try {
    result->EnsurePages(capture.next_, cancelled);
    // Range construction owns batching; a sparse source is scanned by mappings.
    for (uint64_t n = 1; n <= capture.objects_; ++n) {
      const ObjectKey source{capture.space_, n}, destination{result->Space(), n};
      const auto described = RetryAdmission(*storage, [&] { return capture.view_.Describe(source); }, cancelled);
      const auto size =
          std::min<uint64_t>(described.size_,
                             capture.next_ > (n - 1) * capture.options_.pages_per_object_
                                 ? (capture.next_ - (n - 1) * capture.options_.pages_per_object_) * BUSTUB_PAGE_SIZE
                                 : 0);
      for (uint64_t offset = 0; offset < size;) {
        const auto resolved =
            RetryAdmission(*storage, [&] { return capture.view_.Resolve(source, offset, size - offset); }, cancelled);
        if (resolved.spans_.empty()) throw std::runtime_error("clone mapping made no progress");
        for (const auto &span : resolved.spans_) {
          if (!span.data_) continue;
          if (!capture.pages_) {
            storage->ShareObjectRangeBatched([&capture] { return capture.view_; }, source, destination, span.offset_,
                                             span.size_, span.offset_, cancelled);
            continue;
          }
          const auto first = (n - 1) * capture.options_.pages_per_object_;
          auto page =
              std::lower_bound(capture.pages_->begin(), capture.pages_->end(), first + span.offset_ / BUSTUB_PAGE_SIZE);
          while (page != capture.pages_->end()) {
            const auto begin = (static_cast<uint64_t>(*page) - first) * BUSTUB_PAGE_SIZE;
            if (begin >= span.offset_ + span.size_) break;
            auto last = page + 1;
            while (last != capture.pages_->end() && *last == *(last - 1) + 1 &&
                   (static_cast<uint64_t>(*last) - first) * BUSTUB_PAGE_SIZE < span.offset_ + span.size_)
              ++last;
            const auto start = std::max(begin, span.offset_);
            const auto stop = std::min<uint64_t>((static_cast<uint64_t>(*(last - 1)) - first + 1) * BUSTUB_PAGE_SIZE,
                                                 span.offset_ + span.size_);
            storage->ShareObjectRangeBatched([&capture] { return capture.view_; }, source, destination, start,
                                             stop - start, start, cancelled);
            page = last;
          }
        }
        offset = resolved.spans_.back().offset_ + resolved.spans_.back().size_;
      }
    }
    uint64_t cursor = 1;
    for (;;) {
      const auto entries =
          RetryAdmission(*storage, [&] { return capture.view_.Controls({capture.space_, 0}, cursor, 1); }, cancelled);
      if (entries.empty()) break;
      const auto &e = entries.front();
      ObjectTransaction tx{{}, {{{result->Space(), 0}, e.item_, std::vector<std::byte>{std::byte{1}, std::byte{2}}}}};
      Submit(*storage, tx, cancelled);
      cursor = e.item_ + 1;
    }
  } catch (...) {
    // Create returned only after descriptor and registry became durable.
    if (on_abandoned) on_abandoned(result->Space());
    throw;
  }
  return result;
}
void ObjectPageStorage::Seal(uint64_t next_page, const std::atomic<bool> *cancelled) {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  impl_->Writable();
  ObjectTransaction tx{{}, {{{impl_->space_, 0}, 0, Descriptor(impl_->options_, impl_->objects_, next_page)}}};
  Submit(*impl_->storage_, tx, cancelled);
  impl_->sealed_ = next_page;
}
auto ObjectPageStorage::SealedPageCount() const -> uint64_t {
  if (!impl_->sealed_) throw std::runtime_error("checkpoint does not name an immutable workspace");
  return *impl_->sealed_;
}
auto ObjectPageStorage::Space() const -> uint64_t { return impl_->space_; }
auto ObjectPageStorage::MemoryAlignment() const -> size_t { return impl_->caps_.memory_alignment_; }
auto ObjectPageStorage::MaxBatchPages() const -> size_t { return impl_->caps_.max_batch_pages_; }
auto ObjectPageStorage::WriteDomain(page_id_t page) const -> uint64_t { return impl_->Key(page).number_; }
void ObjectPageStorage::EnsurePages(uint64_t count) { EnsurePages(count, nullptr); }
void ObjectPageStorage::EnsurePages(uint64_t count, const std::atomic<bool> *cancelled) {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  impl_->Writable();
  const uint64_t needed = (count + impl_->options_.pages_per_object_ - 1) / impl_->options_.pages_per_object_;
  while (impl_->objects_ < needed) {
    const auto next = impl_->objects_ + 1;
    ObjectTransaction tx;
    tx.objects_.push_back({ObjectOperation::Create,
                           {impl_->space_, next},
                           uint64_t{impl_->options_.pages_per_object_} * BUSTUB_PAGE_SIZE,
                           ObjectSizeMode::Variable,
                           {}});
    tx.controls_.push_back({{impl_->space_, 0}, 0, Descriptor(impl_->options_, next)});
    Submit(*impl_->storage_, tx, cancelled);
    impl_->objects_ = next;
  }
}
void ObjectPageStorage::Read(const PageBuffer &b) {
  auto read = RetryAdmission(*impl_->storage_, [&] {
    impl_->CheckPage(b.page_);
    return impl_->storage_->ReadObjectInto(impl_->storage_->Objects(), impl_->Key(b.page_), impl_->Offset(b.page_),
                                           BUSTUB_PAGE_SIZE, {b.data_, b.capacity_, b.owner_});
  });
  read.Finish();
  if (read.Size() != BUSTUB_PAGE_SIZE) throw std::runtime_error("short database page");
}
auto ObjectPageStorage::Prefetch(const PageBuffer &b, std::function<void(std::exception_ptr)> complete) -> bool {
  impl_->CheckPage(b.page_);
  return impl_->storage_->PrefetchObjectInto(impl_->storage_->Objects(), impl_->Key(b.page_), impl_->Offset(b.page_),
                                             BUSTUB_PAGE_SIZE, {b.data_, b.capacity_, b.owner_}, std::move(complete));
}
void ObjectPageStorage::Write(const std::vector<PageBuffer> &buffers) { Write(buffers, nullptr); }
void ObjectPageStorage::Write(const std::vector<PageBuffer> &buffers, const std::atomic<bool> *cancelled) {
  impl_->Writable();
  ObjectTransaction tx;
  for (const auto &b : buffers) {
    RetryAdmission(*impl_->storage_, [&] { impl_->CheckPage(b.page_); }, cancelled);
    ObjectMutation op{ObjectOperation::Write, impl_->Key(b.page_), impl_->Offset(b.page_), ObjectSizeMode::Fixed, {}};
    op.source_ = ObjectWriteSource{b.data_, BUSTUB_PAGE_SIZE, b.capacity_, b.owner_};
    tx.objects_.push_back(std::move(op));
  }
  Submit(*impl_->storage_, tx, cancelled);
}
void ObjectPageStorage::Delete(page_id_t page) {
  // Legacy index/cache deletion has no durable parent-change proof. It must not
  // release storage. F36 uses the explicit retirement protocol instead.
  (void)page;
}
void ObjectPageStorage::RetirePage(page_id_t page, page_id_t link,
                                   const std::array<char, BUSTUB_PAGE_SIZE> &replacement) {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  impl_->Writable();
  RetryAdmission(*impl_->storage_, [&] { impl_->CheckPage(page); });
  RetryAdmission(*impl_->storage_, [&] { impl_->CheckPage(link); });
  ObjectMutation write{ObjectOperation::Write, impl_->Key(link), impl_->Offset(link), ObjectSizeMode::Fixed, {}};
  write.bytes_.resize(BUSTUB_PAGE_SIZE);
  std::memcpy(write.bytes_.data(), replacement.data(), replacement.size());
  ObjectTransaction tx;
  tx.objects_.push_back(std::move(write));
  tx.controls_.push_back({{impl_->space_, 0},
                          uint64_t{static_cast<uint32_t>(page)} + 1,
                          std::vector<std::byte>{std::byte{1}, std::byte{1}}});
  impl_->pending_pages_.insert(page);  // Reserve publication memory before durable work.
  try {
    Submit(*impl_->storage_, tx);  // A: link replacement and pending retirement are one commit.
  } catch (...) {
    impl_->pending_pages_.erase(page);
    throw;  // Caller fences the cache; reopening resolves an indeterminate result.
  }
}
void ObjectPageStorage::ReclaimRetiredPages() {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  impl_->Reclaim(4);  // B: hole + persistent old-ID rejection, bounded per maintenance call.
}
void ObjectPageStorage::Retire() {
  std::lock_guard<std::mutex> lock(impl_->allocation_);
  if (impl_->retired_) {
    return;
  }
  // Object zero is the immutable business manifest, not a database page object.
  // A crash before root publication leaves it in this registered candidate.
  bool manifest = false;
  try {
    impl_->storage_->Objects().Describe({impl_->space_, 0});
    manifest = true;
  } catch (const ObjectMappingError &e) {
    if (e.Code() != ObjectMappingErrorCode::NotFound) throw;
  }
  if (manifest) {
    const ObjectKey key{impl_->space_, 0};
    for (;;) {
      uint64_t length;
      {
        const auto view = impl_->storage_->Objects();
        if (view.Describe(key).size_ == 0) break;
        length = view.PlanTailTrim(key, impl_->caps_.max_write_bytes_);
      }
      ObjectTransaction trim{{{ObjectOperation::Resize,
                               key,
                               length,
                               ObjectSizeMode::Variable,
                               {}}},
                             {}};
      Submit(*impl_->storage_, trim);
    }
    ObjectTransaction remove{{{ObjectOperation::Remove, key, 0, ObjectSizeMode::Variable, {}}}, {}};
    Submit(*impl_->storage_, remove);
  }
  while (!impl_->pending_pages_.empty()) {
    impl_->Reclaim(4);
  }
  while (impl_->objects_ != 0) {
    const auto last = impl_->objects_;
    const ObjectKey key{impl_->space_, last};
    for (;;) {
      uint64_t length;
      {
        const auto view = impl_->storage_->Objects();
        if (view.Describe(key).size_ == 0) {
          break;
        }
        length = view.PlanTailTrim(key, impl_->caps_.max_write_bytes_);
      }
      ObjectTransaction trim;
      trim.objects_.push_back({ObjectOperation::Resize, key, length, ObjectSizeMode::Fixed, {}});
      Submit(*impl_->storage_, trim);
    }
    ObjectTransaction tx;
    tx.objects_.push_back({ObjectOperation::Remove, {impl_->space_, last}, 0, ObjectSizeMode::Fixed, {}});
    tx.controls_.push_back({{impl_->space_, 0}, 0, Descriptor(impl_->options_, last - 1)});
    Submit(*impl_->storage_, tx);
    --impl_->objects_;
  }
  for (;;) {
    const auto records = impl_->storage_->Objects().Controls({impl_->space_, 0}, 1, 1);
    if (records.empty()) {
      break;
    }
    ObjectTransaction erase{{}, {{{impl_->space_, 0}, records.front().item_, std::nullopt}}};
    Submit(*impl_->storage_, erase);
  }
  ObjectTransaction tx{
      {}, {{{impl_->space_, 0}, 0, std::nullopt}, {impl_->options_.registry_, impl_->space_, std::nullopt}}};
  Submit(*impl_->storage_, tx);
  impl_->retired_ = true;
}
}  // namespace bustub
