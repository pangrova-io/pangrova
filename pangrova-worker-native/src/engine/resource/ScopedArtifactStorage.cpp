#include "engine/resource/ScopedArtifactStorage.h"
#ifdef PANGROVA_LINK_OSS_READER
#include "engine/resource/oss/OssScopedVersionReader.h"
#endif
#include "engine/resource/FileContentIdentity.h"
#include "engine/split/ExactSourceIdentity.h"

#include <algorithm>
#include <istream>
#include <stdexcept>
#include <utility>

#include "lance/LanceStorageContext.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {
namespace {

struct PoolPayload {
  std::shared_ptr<facebook::velox::memory::MemoryPool> pool;
  void* data = nullptr;
  int64_t bytes = 0;
  ~PoolPayload() noexcept {
    if (data) {
      try { pool->free(data, bytes); }
      catch (...) { std::terminate(); }
    }
  }
  static void release(void* owner) noexcept { delete static_cast<PoolPayload*>(owner); }
};

struct ReturnedBytes {
  LanceCBuffer value{};
  ~ReturnedBytes() { lance_ffi_buffer_free(value); }
};

const std::string& checkedBinding(const std::string& binding) {
  if (binding.empty() || lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION) {
    throw std::runtime_error("Scoped artifact backend requires exact Native ABI and storage authority");
  }
  return binding;
}

}  // namespace

struct ScopedArtifactStorage::Impl {
  explicit Impl(const std::string& binding) : storage(checkedBinding(binding)) {}
  lance::LanceStorageContext storage;
};

namespace {
using SourceReaderHandle = std::unique_ptr<LanceCVersionReader, decltype(&lance_ffi_version_reader_close)>;

class S3ScopedObjectVersionReader final : public ScopedObjectVersionReader {
 public:
  explicit S3ScopedObjectVersionReader(SourceReaderHandle reader) : reader_(std::move(reader)) {}
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    if (context.stopped && context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    if (ScopedRangeReadContext::Clock::now() >= context.deadline) {
      throw ScopedRangeReadError(RangeStatus::DEADLINE);
    }
    if (!destination || count == 0 || count > 8ULL * 1024 * 1024) {
      throw ScopedRangeReadError(RangeStatus::INVALID_RANGE);
    }
    if (context.beforeCall) context.beforeCall();
    const auto status = lance_ffi_version_reader_read_with_timeout(reader_.get(), offset,
        reinterpret_cast<uint8_t*>(destination), static_cast<size_t>(count), remainingMillis(context));
    if (status == LANCE_C_READ_DEADLINE) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    if (status != LANCE_C_READ_OK) throw ScopedRangeReadError(RangeStatus::TRANSPORT);
  }

  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    if (!context.stopped || !context.beforeCall || context.deadline == ScopedRangeReadContext::Clock::time_point::max()) {
      throw ScopedRangeReadError(RangeStatus::UNSUPPORTED);
    }
    if (context.stopped()) throw ScopedRangeReadError(RangeStatus::REVOKED);
    if (ScopedRangeReadContext::Clock::now() >= context.deadline) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    context.beforeCall();
    LanceCObjectStat observed{};
    const auto status = lance_ffi_version_reader_stat(reader_.get(), remainingMillis(context), &observed);
    switch (status) {
      case LANCE_C_STAT_OK: break;
      case LANCE_C_STAT_DEADLINE: throw ScopedRangeReadError(RangeStatus::DEADLINE);
      case LANCE_C_STAT_AUTHORIZATION: throw ScopedRangeReadError(RangeStatus::AUTHORIZATION);
      case LANCE_C_STAT_RESPONSE: throw ScopedRangeReadError(RangeStatus::RESPONSE);
      default: throw ScopedRangeReadError(RangeStatus::TRANSPORT);
    }
    if (observed.version_len == 0 || observed.version_len > PANGROVA_LANCE_STAT_MAX_VERSION_BYTES ||
        observed.etag_len > PANGROVA_LANCE_STAT_MAX_ETAG_BYTES) {
      throw ScopedRangeReadError(RangeStatus::RESPONSE);
    }
    std::optional<std::string> etag;
    if (observed.etag_len) {
      etag.emplace(reinterpret_cast<const char*>(observed.etag), observed.etag_len);
    }
    return ObservedObjectStat(std::string(reinterpret_cast<const char*>(observed.version), observed.version_len),
        observed.size, std::chrono::sys_seconds{std::chrono::seconds{observed.last_modified_seconds}}, std::move(etag));
  }

 private:
  static uint64_t remainingMillis(const ScopedRangeReadContext& context) {
    const auto now = ScopedRangeReadContext::Clock::now();
    if (context.deadline <= now) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    const auto until = std::min(context.deadline, now + std::chrono::seconds(30));
    const auto millis = std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count();
    if (millis <= 0) throw ScopedRangeReadError(RangeStatus::DEADLINE);
    return static_cast<uint64_t>(millis);
  }

  const SourceReaderHandle reader_;
};
}  // namespace

std::unique_ptr<ScopedObjectVersionReader> ScopedArtifactStorage::openSourceReader(
    const protocol::v2::DataSplit& selected, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const ScopedSourceReaderFactory& ossProvider) {
  const auto source = split::requireExactSourceIdentity(selected);
  (void)split::requireExactSourceStorageRoute(source, storage, tenant);
  if (source.provider == protocol::v2::ExactObjectRevisionRef::PROVIDER_OSS) {
    if (!ossProvider) {
#ifdef PANGROVA_LINK_OSS_READER
      return openPrivateOssSourceReader(selected, storage, tenant);
#else
      throw std::invalid_argument("Native OSS exact source provider is unavailable");
#endif
    }
    auto reader = ossProvider(selected, storage, tenant);
    if (!reader) throw std::invalid_argument("Native OSS exact source provider returned no reader");
    return reader;
  }
  if (source.provider != protocol::v2::ExactObjectRevisionRef::PROVIDER_S3) {
    throw std::invalid_argument("Invalid exact scoped source authority");
  }
  // The original Rust scoped S3 reader owns its storage state; only the S3
  // branch constructs this existing FFI storage authority.
  ScopedArtifactStorage authority(storage.SerializeAsString());
  const auto* scope = reinterpret_cast<const uint8_t*>(source.scope_sha256.data());
  const auto* catalog = reinterpret_cast<const uint8_t*>(source.catalog.data());
  const auto openPublished = source.paimon ? lance_ffi_paimon_source_version_reader_open
                                          : lance_ffi_iceberg_source_version_reader_open;
  auto* handle = source.table_root.empty()
      ? lance_ffi_source_version_reader_open(authority.impl_->storage.get(), source.uri.c_str(),
          source.provider_version.c_str(), source.size, scope, catalog, source.catalog.size(), tenant.c_str())
      : openPublished(authority.impl_->storage.get(), source.uri.c_str(),
          source.provider_version.c_str(), source.size, scope, catalog, source.catalog.size(), tenant.c_str(),
          source.table_root.c_str());
  SourceReaderHandle reader(handle, lance_ffi_version_reader_close);
  if (!reader) {
    throw std::runtime_error("Exact source revision differs from the scoped Native authority");
  }
  return std::make_unique<S3ScopedObjectVersionReader>(std::move(reader));
}

ScopedArtifactStorage::ScopedArtifactStorage(const std::string& binding)
    : impl_(std::make_unique<Impl>(binding)) {}

ScopedArtifactStorage::~ScopedArtifactStorage() = default;

std::string ScopedArtifactStorage::putVersionedFile(
    std::istream& source, const std::string& uri, uint64_t size,
    const std::string& sha256, facebook::velox::memory::MemoryPool* pool) {
  // First version uses one conditional PUT with an actual task-owned payload.
  // Larger outputs must be repartitioned, not written without version proof.
  constexpr uint64_t kMaximumVersionedPutBytes = 64ULL * 1024 * 1024;
  if (!pool || size == 0 || size > kMaximumVersionedPutBytes || sha256.size() != 32) {
    throw std::runtime_error("Scoped artifact PUT exceeds bounded Native payload");
  }
  auto owner = std::make_unique<PoolPayload>();
  owner->pool = pool->shared_from_this();
  owner->bytes = static_cast<int64_t>(size);
  owner->data = pool->allocate(owner->bytes);
  readExactFileBytes(source, {static_cast<char*>(owner->data), static_cast<size_t>(owner->bytes)});
  ReturnedBytes receipt;
  const LanceCNativePayload payload{static_cast<uint8_t*>(owner->data),
      static_cast<size_t>(owner->bytes), owner.get(), &PoolPayload::release};
  owner.release(); // FFI owns the exact allocation from entry, including failure.
  if (lance_ffi_artifact_put_versioned(impl_->storage.get(), uri.c_str(),
          reinterpret_cast<const uint8_t*>(sha256.data()), payload, &receipt.value) != 0 ||
      !receipt.value.data || receipt.value.len == 0 || receipt.value.len > 1024) {
    throw std::runtime_error("Immutable artifact create lacks an authoritative S3 version");
  }
  return {reinterpret_cast<const char*>(receipt.value.data), receipt.value.len};
}

void ScopedArtifactStorage::readVersionRange(
    const std::string& uri, const std::string& version, uint64_t object_size,
    uint64_t offset, uint64_t count, char* destination) {
  if (!destination || count == 0 || count > 8ULL * 1024 * 1024 ||
      offset > object_size || count > object_size - offset) {
    throw std::runtime_error("Invalid exact artifact version range");
  }
  ReturnedBytes range;
  if (lance_ffi_artifact_read_version_range(impl_->storage.get(), uri.c_str(),
          version.c_str(), object_size, offset, count, &range.value) != 0 ||
      !range.value.data || range.value.len != count) {
    throw std::runtime_error("Exact artifact version range is unconfirmed");
  }
  std::copy_n(range.value.data, count, destination);
}

}  // namespace pangrova::resource
