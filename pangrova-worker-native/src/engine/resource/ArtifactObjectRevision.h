#pragma once

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace pangrova::resource {

enum class ArtifactObjectProvider { S3, OSS };

// Transport selection only: this helper never grants a provider or an
// artifact operation. The existing scoped owner remains authoritative.
inline std::optional<ArtifactObjectProvider> artifactObjectProviderForUri(std::string_view uri) noexcept {
  if (uri.starts_with("s3://")) return ArtifactObjectProvider::S3;
  if (uri.starts_with("oss://")) return ArtifactObjectProvider::OSS;
  return std::nullopt;
}

inline std::string_view artifactObjectProviderScheme(ArtifactObjectProvider provider) {
  switch (provider) {
    case ArtifactObjectProvider::S3: return "s3://";
    case ArtifactObjectProvider::OSS: return "oss://";
  }
  throw std::invalid_argument("Unknown artifact object provider");
}

// Immutable original provider observation. This typed identity carries no
// storage admission: a scoped backend independently owns deployment, tenant,
// warehouse and original revision validation before issuing I/O.
class ArtifactObjectRevision final {
 public:
  ArtifactObjectRevision(ArtifactObjectProvider provider, std::string uri, std::string version,
      uint64_t size, std::string sha256)
      : provider_(provider), uri_(std::move(uri)), version_(std::move(version)),
        size_(size), sha256_(std::move(sha256)) {
    const auto scheme = artifactObjectProviderScheme(provider_);
    const auto object = std::string_view(uri_).starts_with(scheme)
        ? std::string_view(uri_).substr(scheme.size()) : std::string_view{};
    const auto separator = object.find('/');
    if (!uri_.starts_with(scheme) || separator == std::string_view::npos
        || separator == 0 || separator == object.size() - 1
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
