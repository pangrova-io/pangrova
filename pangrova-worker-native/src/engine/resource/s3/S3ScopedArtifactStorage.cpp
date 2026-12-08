#include "engine/resource/s3/S3ScopedArtifactStorage.h"
#include "engine/resource/PreparedArtifactPayload.h"

#include <algorithm>
#include <istream>
#include <stdexcept>
#include <utility>

#include "pangrova_fs_ffi.h"
#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {
namespace {

struct ReturnedBytes {
  PangrovaFsBuffer value{};
  ~ReturnedBytes() { pangrova_fs_buffer_free(value); }
};

using StorageHandle = std::unique_ptr<PangrovaFsS3Storage, decltype(&pangrova_fs_s3_close)>;

StorageHandle openStorage(const std::string& binding) {
  if (binding.empty() || pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION) {
    throw std::runtime_error("Scoped artifact backend requires exact Native filesystem ABI");
  }
  StorageHandle storage(pangrova_fs_s3_open(
      reinterpret_cast<const uint8_t*>(binding.data()), binding.size()), pangrova_fs_s3_close);
  if (!storage) throw std::invalid_argument("Invalid Worker-local S3 filesystem authority");
  return storage;
}

class S3ScopedArtifactStorage final : public ScopedArtifactStorage {
 public:
  explicit S3ScopedArtifactStorage(const std::string& binding) : storage_(openStorage(binding)) {}

  ArtifactObjectProvider provider() const noexcept override { return ArtifactObjectProvider::S3; }
  void readOriginalVersionRange(const ArtifactObjectRevision& object,
      uint64_t offset, uint64_t count, char* destination) override;

 private:
  ArtifactObjectRevision putPreparedVersion(std::istream& source, const ArtifactObjectDraft& draft,
      facebook::velox::memory::MemoryPool* pool) override;

  StorageHandle storage_;
};

ArtifactObjectRevision S3ScopedArtifactStorage::putPreparedVersion(
    std::istream& source, const ArtifactObjectDraft& draft,
    facebook::velox::memory::MemoryPool* pool) {
  const auto& uri = draft.uri();
  const auto& sha256 = draft.content().sha256;
  const auto size = draft.content().size;
  // S3 retains its independent Rust checksum validation and single
  // conditional PUT. Share the exact C++ payload owner with OSS first.
  using Pool = facebook::velox::memory::MemoryPool;
  auto owner = prepareArtifactPayload(source, draft, pool ? pool->shared_from_this() : std::shared_ptr<Pool>{});
  ReturnedBytes receipt;
  const PangrovaFsNativePayload payload{reinterpret_cast<uint8_t*>(owner->data()),
      owner->size(), owner.get(), &releasePreparedArtifactPayload<Pool>};
  owner.release(); // FFI owns the exact allocation from entry, including failure.
  if (pangrova_fs_artifact_put_versioned(storage_.get(), uri.c_str(),
          reinterpret_cast<const uint8_t*>(sha256.data()), payload, &receipt.value) != 0 ||
      !receipt.value.data || receipt.value.len == 0 || receipt.value.len > 1024) {
    throw std::runtime_error("Immutable artifact create lacks an authoritative S3 version");
  }
  return ArtifactObjectRevision(provider(), uri,
      {reinterpret_cast<const char*>(receipt.value.data), receipt.value.len}, size, sha256);
}

void S3ScopedArtifactStorage::readOriginalVersionRange(const ArtifactObjectRevision& object,
    uint64_t offset, uint64_t count, char* destination) {
  const auto object_size = object.size();
  ReturnedBytes range;
  if (pangrova_fs_artifact_read_version_range(storage_.get(), object.uri().c_str(),
          object.version().c_str(), object_size, offset, count, &range.value) != 0 ||
      !range.value.data || range.value.len != count) {
    throw std::runtime_error("Exact artifact version range is unconfirmed");
  }
  std::copy_n(range.value.data, count, destination);
}

}  // namespace

std::unique_ptr<ScopedArtifactStorage> openScopedS3ArtifactStorage(const std::string& binding) {
  return std::make_unique<S3ScopedArtifactStorage>(binding);
}

}  // namespace pangrova::resource
