// Isolated regression using test/archives/S5-journal-recycling.tar.gz at 87f4357.
// Compile with the archived fixture.h include directory and link with --wrap=pwrite.
#include "fixture.h"

#include <atomic>
#include <iostream>
#include <optional>
#include <string>

using namespace bustub;

namespace {
std::atomic<unsigned> metadata_writes{0};

void Drain(MetadataEngine &engine) {
  for (;;) {
    auto result = engine.Writeback(4);
    s5::Require(result.outcome_ != MetadataWritebackOutcome::Failed, "writeback failed");
    if (result.outcome_ == MetadataWritebackOutcome::Clean) return;
  }
}
}  // namespace

extern "C" ssize_t __real_pwrite(int fd, const void *data, size_t size, off_t offset);
extern "C" ssize_t __wrap_pwrite(int fd, const void *data, size_t size, off_t offset) {
  if (offset >= 2 * static_cast<off_t>(s5::MIB) && offset < 3 * static_cast<off_t>(s5::MIB)) ++metadata_writes;
  return __real_pwrite(fd, data, size, offset);
}

int main() try {
  s5::Image image;
  s5::Stack stack(image.path, true);
  stack.metadata.max_live_pages_ = 32;
  MetadataEngine engine(stack.boot, stack.jid, stack.journal, stack.metadata);
  engine.Create();
  s5::Model model;
  for (unsigned k = 0; k < 36; ++k) {
    s5::Put(engine, k, 4300, k + 1, model);
    Drain(engine);
    if (k % 6 == 5) {
      s5::Require(engine.Checkpoint(4).outcome_ == MetadataCheckpointOutcome::Durable, "checkpoint failed");
    }
  }

  std::optional<MetadataSnapshot> old(engine.Read());
  // Keep several new versions pending together. The old disk versions still
  // belong to the reader, including those displaced from RAM by later writes.
  unsigned updated = 0;
  for (; updated < 36; ++updated) {
    try {
      s5::Put(engine, updated, 4300, updated + 101, model);
    } catch (const MetadataCommitBusy &) {
      break;  // This is setup pressure and never satisfies the writeback assertion.
    }
  }
  s5::Require(updated > 0, "no pending replacements");
  const auto before = metadata_writes.load();
  bool busy = false;
  try {
    engine.Writeback(32);
  } catch (const MetadataCommitBusy &e) {
    busy = std::string(e.what()) == "metadata bodies held by dirty versions or readers";
  }
  s5::Require(busy, "writeback did not hit cold old-body pressure");
  s5::Require(metadata_writes.load() == before, "a metadata overwrite started before preservation succeeded");
  s5::Require(old->Get(s5::Key(0)) == s5::Value(4300, 1), "old reader lost its original bytes");
  old.reset();
  Drain(engine);
  s5::Require(metadata_writes.load() > before, "pending replacements never reached the page device");
  for (unsigned k = 0; k < 36; ++k) {
    s5::Require(engine.Read().Get(s5::Key(k)) == s5::Value(4300, k + (k < updated ? 101 : 1)),
                "current value differs from the submitted input");
  }
  std::cout << "preserved old bytes and drained " << updated << " pending replacements\n";
} catch (const std::exception &error) {
  std::cerr << "metadata preserve regression failed: " << error.what() << '\n';
  return 1;
}
