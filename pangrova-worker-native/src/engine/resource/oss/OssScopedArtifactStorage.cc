#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/FileContentIdentity.h"

#include <stdexcept>
#include <utility>
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {
namespace {
namespace pb = protocol::v2;
constexpr uint64_t kMaximumVersionedPutBytes = 64ULL * 1024 * 1024;

std::shared_ptr<const OssProviderSession> openSession(const std::string& binding) {
  pb::ObjectStoreExecutionBinding parsed;
  if (binding.empty() || binding.size() > 64 * 1024 || !parsed.ParseFromString(binding)) {
    throw std::invalid_argument("Invalid OSS artifact storage binding");
  }
  return openScopedOssProviderSession(parsed);
}

class OssScopedArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit OssScopedArtifactStorage(const std::string& binding) : session_(openSession(binding)) {}
  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::OSS; }

 private:
  void readOriginalVersionRange(const ArtifactObjectRevision& original,
      uint64_t offset, uint64_t count, char* destination) override {
    const auto reader = session_->openVersion(original.uri(), original.version(), original.size());
    reader->readRange(offset, count, destination);
  }

  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) override {
    const auto size = draft.content().size;
    if (!pool || size == 0 || size > kMaximumVersionedPutBytes || draft.content().sha256.size() != 32) {
      throw std::runtime_error("Scoped OSS artifact PUT exceeds bounded Native payload");
    }
    // Borrow and retain the actual task allocation until the provider
    // completes; no second payload allocation or detached write.
    auto* data = pool->allocate(static_cast<int64_t>(size));
    struct PoolGuard {
      facebook::velox::memory::MemoryPool* pool;
      void* data;
      int64_t bytes;
      ~PoolGuard() { if (data) pool->free(data, bytes); }
    } guard{pool, data, static_cast<int64_t>(size)};
    auto body = std::span<char>(static_cast<char*>(data), static_cast<size_t>(size));
    readExactFileBytes(source, body, draft.content());
    auto version = session_->putVersioned(draft.uri(), body);
    return ArtifactObjectRevision(provider(), draft.uri(), std::move(version), size, draft.content().sha256);
  }
  const std::shared_ptr<const OssProviderSession> session_;
};
}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding) {
  return std::make_unique<OssScopedArtifactStorage>(binding);
}

}  // namespace pangrova::resource
