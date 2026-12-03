// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <string>

namespace facebook::velox::memory { class MemoryPool; }

namespace pangrova::artifact {

struct ImmutableArtifactObject {
  std::string uri;
  std::string sha256;
  uint64_t size_bytes{0};
  std::string s3_version_id{};
};

/** Writes a local build output as a content-addressed immutable object. */
class ImmutableArtifactWriter final {
 public:
  static ImmutableArtifactObject putFile(
      const std::string& local_path,
      const std::string& staging_uri,
      const std::string& object_role,
      const std::string& storage_binding = {},
      facebook::velox::memory::MemoryPool* task_pool = nullptr);
};

}  // namespace pangrova::artifact
