#include "engine/resource/s3/S3ExactObjectSession.h"
#include "engine/resource/s3/S3ScopedVersionReader.h"
#include "velox/common/memory/MemoryPool.h"

#include <algorithm>
#include <stdexcept>

namespace pangrova::resource {
namespace {
constexpr uint64_t kMaximumPayloadBytes = 64ULL * 1024 * 1024;
constexpr size_t kWindowBytes = 64 * 1024;
constexpr auto provider = protocol::v2::ExactObjectRevisionRef::PROVIDER_S3;

struct ReturnedVersion {
  PangrovaFsBuffer value{};
  ~ReturnedVersion() { pangrova_fs_buffer_free(value); }
};
struct Payload {
  std::unique_ptr<S3ExactObjectSession::Buffer> buffer;
  std::shared_ptr<std::atomic_bool> joined;
  static void release(void* owner) noexcept {
    std::unique_ptr<Payload> value(static_cast<Payload*>(owner));
    value->buffer.reset();
    value->joined->store(true);
  }
};
}  // namespace

S3ExactObjectSession::S3ExactObjectSession(const protocol::v2::ObjectStoreExecutionBinding& storage,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string root, std::string scope,
    std::string tenant, const std::string& firstOriginalUri)
    : storage_(storage), catalog_(catalog.SerializeAsString()), root_(std::move(root)),
      scope_(std::move(scope)), tenant_(std::move(tenant)) {
  (void)requireRoute(firstOriginalUri);
  if (pangrova_fs_abi_version() != PANGROVA_FS_ABI_VERSION) {
    throw std::runtime_error("Original S3 session requires the exact official filesystem ABI");
  }
  const auto binding = storage.SerializeAsString();
  session_.reset(pangrova_fs_s3_open(reinterpret_cast<const uint8_t*>(binding.data()), binding.size()));
  if (!session_) throw std::runtime_error("Original admitted S3 session is unavailable");
}

std::string S3ExactObjectSession::requireRoute(const std::string& uri) const {
  const auto [bucket, key] = requireExactObjectLocation(provider, uri, false);
  (void)bucket;
  (void)requireOrdinaryFileRoute({provider, uri, key, scope_, catalog_, root_,
      ExactObjectRouteProfile::ManagedSource}, storage_, tenant_);
  return std::string(key);
}

std::unique_ptr<S3ExactObjectSession::Buffer> S3ExactObjectSession::prepare(std::istream& source,
    const FileContentIdentity& content, std::shared_ptr<Pool> pool, const std::function<void()>& checkpoint) {
  if (!pool || !checkpoint || content.size == 0 || content.size > kMaximumPayloadBytes ||
      content.sha256.size() != 32) {
    throw std::invalid_argument("Original S3 body exceeds its bounded task allocation");
  }
  checkpoint();
  auto result = std::make_unique<Buffer>(std::move(pool), content.size);
  ExactFilePayloadReader reader(source, content);
  auto remaining = std::span(result->data(), result->size());
  while (!remaining.empty()) {
    checkpoint();
    auto observed = reader.readNext(remaining.first(std::min(kWindowBytes, remaining.size())));
    remaining = remaining.subspan(observed.size());
  }
  reader.finish();
  checkpoint();
  return result;
}

S3ExactObjectSession::PutOutcome S3ExactObjectSession::putOnce(const std::string& uri,
    const FileContentIdentity& content, std::unique_ptr<Buffer> payload) const {
  (void)requireRoute(uri);
  if (!payload || payload->size() != content.size || content.sha256.size() != 32) {
    throw std::invalid_argument("Original S3 body differs from its closed file extent");
  }
  auto joined = std::make_shared<std::atomic_bool>(false);
  auto owner = std::make_unique<Payload>(Payload{std::move(payload), joined});
  PangrovaFsNativePayload wire{reinterpret_cast<uint8_t*>(owner->buffer->data()),
      owner->buffer->size(), owner.get(), &Payload::release};
  ReturnedVersion version;
  owner.release();
  // The original FS ABI2 name is historical. Its private implementation
  // performs official S3 conditional-create on the passed scoped session and
  // adopts this buffer on entry. No artifact receipt or permission is supplied.
  if (pangrova_fs_artifact_put_versioned(session_.get(), uri.c_str(),
        reinterpret_cast<const uint8_t*>(content.sha256.data()), wire, &version.value) != 0 ||
      !version.value.data || version.value.len == 0 || version.value.len > 1024) {
    throw std::runtime_error("No authoritative original S3 create acknowledgement");
  }
  return {{reinterpret_cast<const char*>(version.value.data), version.value.len}, joined->load()};
}

std::unique_ptr<ScopedObjectVersionReader> S3ExactObjectSession::openVersion(const std::string& uri,
    const protocol::v2::ExactObjectRevisionRef& revision) const {
  const auto key = requireRoute(uri);
  if (!validExactObjectRevisionEnvelope(revision) || revision.provider() != provider ||
      revision.scope_sha256() != scope_ || revision.object_key() != key) {
    throw std::invalid_argument("Original S3 reader differs from its retained provider version");
  }
  return openScopedS3VersionReader(session_.get(), uri, revision.version_id(), revision.size_bytes());
}

}  // namespace pangrova::resource
