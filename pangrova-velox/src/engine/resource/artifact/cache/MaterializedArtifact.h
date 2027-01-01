// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>

namespace pangrova::resource {

/** A pinned, checksum-verified immutable object in Worker-local storage. */
struct MaterializedArtifact final {
  MaterializedArtifact() = default;
  MaterializedArtifact(
      std::string path,
      uint64_t size,
      uint64_t downloaded)
      : local_path(std::move(path)),
        size_bytes(size),
        downloaded_bytes(downloaded) {}

  std::string local_path;
  uint64_t size_bytes{0};
  uint64_t downloaded_bytes{0};

 private:
  // Keeps the cache entry pinned while a task may still open/read local_path.
  std::shared_ptr<const void> lease_;
  friend class ImmutableArtifactCache;
};

}  // namespace pangrova::resource
