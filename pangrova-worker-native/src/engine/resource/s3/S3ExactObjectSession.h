#pragma once

#include "engine/resource/ExactObjectRoute.h"
#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/RetainedPoolBuffer.h"
#include "engine/resource/ScopedObjectVersionReader.h"
#include "pangrova_fs_ffi.h"

#include <atomic>
#include <memory>
#include <string>

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::resource {
// Neutral official S3 data-plane transport. Only an original admitted managed
// source route may construct this owner; the calling task retains its separate
// durable START/ACK/VERIFY authority. No generic artifact authority is consumed.
class S3ExactObjectSession final {
 public:
  using Pool = facebook::velox::memory::MemoryPool;
  using Buffer = RetainedPoolBuffer<Pool>;
  struct PutOutcome {
    std::string version;
    bool joined;
  };

  S3ExactObjectSession(const protocol::v2::ObjectStoreExecutionBinding& storage,
      const protocol::v2::CatalogExecutionBinding& catalog, std::string root, std::string scope,
      std::string tenant, const std::string& firstOriginalUri);

  // A bounded exact local file is fully validated in its real task pool.
  static std::unique_ptr<Buffer> prepare(std::istream& source, const FileContentIdentity& content,
      std::shared_ptr<Pool> pool, const std::function<void()>& checkpoint);

  // Caller must have durably started this precise original member. Transfers
  // the actual buffer owner, returning the provider's version before confirmation.
  PutOutcome putOnce(const std::string& uri, const FileContentIdentity& content,
      std::unique_ptr<Buffer> payload) const;

  std::unique_ptr<ScopedObjectVersionReader> openVersion(const std::string& uri,
      const protocol::v2::ExactObjectRevisionRef& revision) const;

 private:
  std::string requireRoute(const std::string& uri) const;
  const protocol::v2::ObjectStoreExecutionBinding storage_;
  const std::string catalog_;
  const std::string root_;
  const std::string scope_;
  const std::string tenant_;
  std::unique_ptr<PangrovaFsS3Storage, decltype(&pangrova_fs_s3_close)> session_{nullptr, pangrova_fs_s3_close};
};

}  // namespace pangrova::resource
