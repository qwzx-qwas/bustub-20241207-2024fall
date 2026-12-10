//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// request_fingerprint.cpp
//
//===----------------------------------------------------------------------===//

#include "distributed/request_fingerprint.h"

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

#include "common/byte_codec.h"

namespace bustub {
namespace {

constexpr std::array<std::byte, 24> WRITE_INTENT_DOMAIN{
    std::byte{'B'}, std::byte{'U'}, std::byte{'S'}, std::byte{'T'}, std::byte{'U'}, std::byte{'B'},
    std::byte{'_'}, std::byte{'R'}, std::byte{'A'}, std::byte{'F'}, std::byte{'T'}, std::byte{'_'},
    std::byte{'W'}, std::byte{'R'}, std::byte{'I'}, std::byte{'T'}, std::byte{'E'}, std::byte{'_'},
    std::byte{'I'}, std::byte{'N'}, std::byte{'T'}, std::byte{'E'}, std::byte{'N'}, std::byte{'T'}};
constexpr uint32_t WRITE_SQL_OPERATION = 1;

void WriteBigEndianU32(std::byte *dst, uint32_t value) {
  dst[0] = static_cast<std::byte>((value >> 24U) & 0xffU);
  dst[1] = static_cast<std::byte>((value >> 16U) & 0xffU);
  dst[2] = static_cast<std::byte>((value >> 8U) & 0xffU);
  dst[3] = static_cast<std::byte>(value & 0xffU);
}

static_assert(RequestFingerprintCodec::DIGEST_BYTES == Sha256Digest{}.size());

}  // namespace

void RequestFingerprintV1::Validate() const {
  if (format_version_ != FORMAT_VERSION) {
    throw std::runtime_error("unsupported request fingerprint version");
  }
}

void RequestFingerprintCodec::Validate(const RequestFingerprintV1 &fingerprint) { fingerprint.Validate(); }

auto RequestFingerprintCodec::Encode(const RequestFingerprintV1 &fingerprint) -> std::vector<std::byte> {
  Validate(fingerprint);
  ByteWriter writer;
  writer.PutU32(fingerprint.format_version_);
  writer.PutBytes(fingerprint.digest_.data(), fingerprint.digest_.size());
  return writer.Take();
}

auto RequestFingerprintCodec::Decode(const std::vector<std::byte> &bytes) -> RequestFingerprintV1 {
  if (bytes.size() != ENCODED_BYTES) {
    throw std::runtime_error("invalid request fingerprint length");
  }
  ByteReader reader(bytes);
  RequestFingerprintV1 fingerprint;
  fingerprint.format_version_ = reader.ReadU32();
  const auto digest = reader.ReadBytes(DIGEST_BYTES);
  std::copy(digest.begin(), digest.end(), fingerprint.digest_.begin());
  Validate(fingerprint);
  return fingerprint;
}

auto ComputeWriteIntentFingerprintV1(std::string_view sql) -> RequestFingerprintV1 {
  if (sql.empty()) {
    throw std::runtime_error("write intent SQL is empty");
  }
  if (sql.size() > RequestFingerprintCodec::MAX_WRITE_PAYLOAD_BYTES ||
      sql.size() > std::numeric_limits<uint32_t>::max()) {
    throw std::length_error("write intent SQL exceeds the fingerprint boundary");
  }

  // Stream the 36-byte big-endian header and raw SQL directly into SHA-256 without copying SQL bytes.
  std::array<std::byte, WRITE_INTENT_DOMAIN.size() + 3 * sizeof(uint32_t)> header{};
  std::copy(WRITE_INTENT_DOMAIN.begin(), WRITE_INTENT_DOMAIN.end(), header.begin());
  WriteBigEndianU32(header.data() + WRITE_INTENT_DOMAIN.size(), RequestFingerprintCodec::FORMAT_VERSION);
  WriteBigEndianU32(header.data() + WRITE_INTENT_DOMAIN.size() + sizeof(uint32_t), WRITE_SQL_OPERATION);
  WriteBigEndianU32(header.data() + WRITE_INTENT_DOMAIN.size() + 2 * sizeof(uint32_t),
                    static_cast<uint32_t>(sql.size()));

  Sha256Hasher hasher;
  hasher.Update(header.data(), header.size());
  hasher.Update(sql.data(), sql.size());
  return {RequestFingerprintV1::FORMAT_VERSION, hasher.Finalize()};
}

}  // namespace bustub
