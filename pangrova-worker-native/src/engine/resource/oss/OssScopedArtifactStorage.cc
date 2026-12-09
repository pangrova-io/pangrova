#include "engine/resource/oss/OssScopedArtifactStorage.h"
#include "engine/resource/oss/OssProviderSession.h"
#include "engine/resource/PreparedArtifactPayload.h"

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
    // The same original task-owned payload is retained until the joined
    // OSS provider call returns. No second allocation or detached write.
    using Pool = facebook::velox::memory::MemoryPool;
    auto owner = prepareArtifactPayload(source, draft,
        pool ? pool->shared_from_this() : std::shared_ptr<Pool>{}, checkpoint);
    if (checkpoint) checkpoint();
    auto version = session_->putVersioned(draft.uri(), {owner->data(), owner->size()});
    return ArtifactObjectRevision(provider(), draft.uri(), std::move(version), owner->size(), draft.content().sha256);
  }
  const std::shared_ptr<const OssProviderSession> session_;
};
}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedOssArtifactStorage(const std::string& binding) {
  return std::make_unique<OssScopedArtifactStorage>(binding);
}

}  // namespace pangrova::resource
