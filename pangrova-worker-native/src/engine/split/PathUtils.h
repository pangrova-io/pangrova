#pragma once

#include <algorithm>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/split/LocalFileUri.h"

namespace pangrova::split {

// Strip "file:" prefix from path for local file access.
// Shared utility — eliminates duplication between PangrovaVeloxConnector
// and PaimonDataSourceFactory.
inline std::string stripFilePrefix(const std::string& path) {
  if (path.rfind("file:", 0) == 0) {
    return path.substr(5);
  }
  return path;
}

// Legacy COS/OBS compatibility remains separate from Native OSS. Native
// OSS requires an admitted provider-specific exact-version reader, never an
// S3 route through the ambient filesystem (including metadata/prefetch).
inline std::string normalizeToS3Uri(const std::string& path) {
  constexpr std::string_view oss_scheme = "oss:";
  if (path.size() >= oss_scheme.size() &&
      std::equal(oss_scheme.begin(), oss_scheme.end(), path.begin(),
          [](char expected, char value) {
            return expected == value || (value >= 'A' && value <= 'Z' &&
                expected == value + ('a' - 'A'));
          })) {
    throw std::invalid_argument("Native OSS exact-version route is not qualified");
  }
  if (path.rfind("cos://", 0) == 0) {
    return "s3://" + path.substr(6);
  }
  if (path.rfind("obs://", 0) == 0) {
    return "s3://" + path.substr(6);
  }
  return path;
}

/** Resolve a metadata object URI through the canonical local/S3 path contract. */
inline std::string metadataObjectPath(const std::string& uri) {
  return uri.starts_with("file:")
      ? decodeLocalFileUri(uri) : normalizeToS3Uri(uri);
}

}  // namespace pangrova::split
