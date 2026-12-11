#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/oss/OssVersionedPutBody.h"

#include <mutex>
#include <stdexcept>
#include <utility>
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {
namespace {
namespace pb = protocol::v2;

std::shared_ptr<const OssProviderSession> openSession(const std::string& binding) {
  pb::ObjectStoreExecutionBinding parsed;
  if (binding.empty() || binding.size() > 64 * 1024 || !parsed.ParseFromString(binding)) {
    throw std::invalid_argument("Invalid OSS artifact storage binding");
  }
  if (parsed.has_qualified_lance_oss_blob_write() || parsed.has_qualified_lance_oss_blob_read()) {
    throw std::invalid_argument("Original Blob owners cannot enter generic artifact storage");
  }
  return openScopedOssProviderSession(parsed);
}

class OssScopedArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit OssScopedArtifactStorage(const std::string& binding) : session_(openSession(binding)) {}
  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }

 private:
  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(
      const ArtifactObjectRevision& original) override {
    return session_->openVersion(original.uri(), original.version(), original.size());
  }

  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool, const std::function<void()>& checkpoint) override {
    // Inspect the exact original stream for OSS Content-MD5 using one
    // bounded task window. Release that scratch before the joined provider
    // PUT; its read callback directly consumes the same opened source.
    using Pool = facebook::velox::memory::MemoryPool;
    auto body = withRetainedPoolScratch(pool ? pool->shared_from_this() : std::shared_ptr<Pool>{},
        OssVersionedPutBody::kWindowBytes, [&](std::span<char> scratch) {
          return std::make_unique<OssVersionedPutBody>(source, draft.content(), scratch, checkpoint);
        });
    if (checkpoint) checkpoint();
    auto version = session_->putVersioned(draft.uri(), *body);
    return ArtifactObjectRevision(provider(), draft.uri(), std::move(version), body->size(), draft.content().sha256);
  }
  const std::shared_ptr<const OssProviderSession> session_;
};
// Observe the original immutable provider version and SSE under the same
// joined range context, before its first read. Keep the real cancellation
// predicate visible during the HEAD as well as each bounded range.
class OriginalOssBlobVerifiedReader final : public ScopedObjectVersionReader {
 public:
  OriginalOssBlobVerifiedReader(std::unique_ptr<ScopedObjectVersionReader> underlying,
      std::string version, uint64_t size)
      : underlying_(std::move(underlying)), version_(std::move(version)), size_(size) {}
  ObservedObjectStat statExact(const ScopedRangeReadContext& context) const override {
    auto observed = underlying_->statExact(context);
    if (observed.version != version_ || observed.size != size_) {
      throw std::runtime_error("Original OSS Blob readback differs from its immutable receipt");
    }
    return observed;
  }
  void readRange(uint64_t offset, uint64_t count, char* destination,
      const ScopedRangeReadContext& context) const override {
    {
      std::lock_guard lock(check_);
      if (!observed_) {
        (void)statExact(context);
        observed_ = true;
      }
    }
    underlying_->readRange(offset, count, destination, context);
  }
 private:
  const std::unique_ptr<ScopedObjectVersionReader> underlying_;
  const std::string version_;
  const uint64_t size_;
  mutable std::mutex check_;
  mutable bool observed_{false};
};

// The existing provider implements the real versioned I/O. The original Blob
// stage adds only its explicit role, exact target and input scope, and SSE.
class OriginalOssBlobArtifactStorage final : public ScopedArtifactStorage {
 public:
  OriginalOssBlobArtifactStorage(const std::string& bytes, OriginalOssBlobRoute original,
      std::string_view child) : local_(decode(bytes)), original_(std::move(original)),
      encryption_(encryption(local_)), session_(std::make_shared<const OssProviderSession>(
          requireOriginalOssBlobRoute(original_, child, local_, local_.tenant_id()), local_)) {}
  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }
 private:
  using Role = pb::QualifiedLanceOssBlobWrite;
  static pb::ObjectStoreExecutionBinding decode(const std::string& bytes) {
    pb::ObjectStoreExecutionBinding parsed;
    if (bytes.empty() || bytes.size() > 64 * 1024 || !parsed.ParseFromString(bytes)
        || !parsed.has_qualified_lance_oss_blob_write()) {
      throw std::invalid_argument("Original Blob storage binding is incomplete");
    }
    return parsed;
  }
  static OssEncryptionPolicy encryption(const pb::ObjectStoreExecutionBinding& local) {
    const auto& policy = local.qualified_lance_oss_blob_write();
    if (policy.server_side_encryption() == pb::OrdinaryOssWritePolicy::AES256) return OssEncryptionPolicy("AES256");
    if (policy.server_side_encryption() != pb::OrdinaryOssWritePolicy::KMS) {
      throw std::invalid_argument("Original Blob storage lacks its SSE policy");
    }
    return OssEncryptionPolicy("KMS", policy.kms_key_id());
  }
  std::unique_ptr<ScopedObjectVersionReader> openOriginalVersion(const ArtifactObjectRevision& receipt) override {
    if (original_.role == Role::ORIGINAL_INPUT || (original_.role == Role::STAGE_PRODUCER && !original_.input)) {
      throw std::invalid_argument("Original Blob producer cannot replace independent readback");
    }
    (void)requireOriginalOssBlobRoute(original_, receipt.uri(), local_, local_.tenant_id());
    return std::make_unique<OriginalOssBlobVerifiedReader>(
        session_->openVersion(receipt.uri(), receipt.version(), receipt.size(), encryption_),
        receipt.version(), receipt.size());
  }
  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool, const std::function<void()>& checkpoint) override {
    if (original_.role != Role::ORIGINAL_INPUT && (original_.role != Role::STAGE_PRODUCER || original_.input)) {
      throw std::invalid_argument("Original OSS Blob independent read role cannot publish");
    }
    (void)requireOriginalOssBlobRoute(original_, draft.uri(), local_, local_.tenant_id());
    using Pool = facebook::velox::memory::MemoryPool;
    auto body = withRetainedPoolScratch(pool ? pool->shared_from_this() : std::shared_ptr<Pool>{},
        OssVersionedPutBody::kWindowBytes, [&](std::span<char> scratch) {
          return std::make_unique<OssVersionedPutBody>(source, draft.content(), scratch, checkpoint);
        });
    if (checkpoint) checkpoint();
    auto version = session_->putVersioned(draft.uri(), *body, encryption_);
    return ArtifactObjectRevision(provider(), draft.uri(), std::move(version), body->size(), draft.content().sha256);
  }
  const pb::ObjectStoreExecutionBinding local_;
  const OriginalOssBlobRoute original_;
  const OssEncryptionPolicy encryption_;
  const std::shared_ptr<const OssProviderSession> session_;
};
}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding) {
  return std::make_unique<OssScopedArtifactStorage>(binding);
}

std::unique_ptr<ScopedArtifactStorage> openScopedOriginalOssBlobArtifactStorage(const std::string& binding,
    const OriginalOssBlobRoute& original, std::string_view exactChild) {
  return std::make_unique<OriginalOssBlobArtifactStorage>(binding, original, exactChild);
}

}  // namespace pangrova::resource
