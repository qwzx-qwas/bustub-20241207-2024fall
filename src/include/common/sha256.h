//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// sha256.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace bustub {

using Sha256Digest = std::array<std::byte, 32>;

/** Streaming FIPS 180-4 SHA-256 hasher that avoids copying large inputs into a contiguous preimage buffer. */
class Sha256Hasher {
 public:
  void Update(const void *data, size_t size);
  auto Finalize() -> Sha256Digest;

 private:
  static constexpr size_t BLOCK_BYTES = 64;

  std::array<uint32_t, 8> state_{0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
                                 0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};
  std::array<std::byte, BLOCK_BYTES> buffer_{};
  size_t buffered_{0};
  uint64_t total_bytes_{0};
  bool finalized_{false};
};

/** Compute the SHA-256 digest defined by FIPS 180-4. */
auto Sha256(const std::byte *data, size_t size) -> Sha256Digest;

/** Convenience overload for an owned byte sequence. */
auto Sha256(const std::vector<std::byte> &data) -> Sha256Digest;

}  // namespace bustub
