#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/oss/OssVersionedPutBody.h"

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
}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding) {
  return std::make_unique<OssScopedArtifactStorage>(binding);
}

}  // namespace pangrova::resource
