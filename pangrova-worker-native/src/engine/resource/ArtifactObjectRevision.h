#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace pangrova::resource {

enum class ArtifactObjectProvider { S3, OSS };

// Immutable original provider observation. This typed identity carries no
// storage admission: a scoped backend independently owns deployment, tenant,
// warehouse and original revision validation before issuing I/O.
class ArtifactObjectRevision final {
 public:
  ArtifactObjectRevision(ArtifactObjectProvider provider, std::string uri, std::string version,
      uint64_t size, std::string sha256)
      : provider_(provider), uri_(std::move(uri)), version_(std::move(version)),
        size_(size), sha256_(std::move(sha256)) {
    std::string_view scheme;
    switch (provider_) {
      case ArtifactObjectProvider::S3: scheme = "s3://"; break;
      case ArtifactObjectProvider::OSS: scheme = "oss://"; break;
      default: throw std::invalid_argument("Unknown artifact object provider");
    }
    if (!uri_.starts_with(scheme) || uri_.size() <= scheme.size()
        || version_.empty() || version_ == "null" || version_.size() > 1024
        || size_ == 0 || sha256_.size() != 32) {
      throw std::invalid_argument("Incomplete versioned artifact object identity");
    }
  }

  ArtifactObjectProvider provider() const noexcept { return provider_; }
  const std::string& uri() const noexcept { return uri_; }
  const std::string& version() const noexcept { return version_; }
  uint64_t size() const noexcept { return size_; }
  const std::string& sha256() const noexcept { return sha256_; }

 private:
  const ArtifactObjectProvider provider_;
  const std::string uri_;
  const std::string version_;
  const uint64_t size_;
  const std::string sha256_;
};

}  // namespace pangrova::resource
