// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "capabilities/artifact/VerifiedTabularRangeReader.h"
#include "engine/resource/ScopedArtifactStorage.h"

namespace pangrova::lance {

// One exact destination already reserved by the original input owner. The
// caller imposes attempt scope, fencing and retention; scratch paths are
// never part of this transferable identity.
struct OriginalBlobInputTarget {
  std::string objectId;
  std::string uri;
};

struct RetainedBlobInputMember {
  std::string objectId;
  uint32_t ordinal;
  uint64_t rows;
  resource::ArtifactObjectRevision revision;
};

// Persist an ordered producer result using the same scoped, versioned
// filesystem contract as the Blob stage itself. Real START and ACK owners
// must outlive the call; a successful physical write is recorded even if
// the task stops before the cohort is complete. Never infer provider
// versions or return a partly complete winner cohort.
std::vector<RetainedBlobInputMember> retainOriginalBlobInput(
    const std::vector<artifact::TabularRangeFile>& original,
    const std::vector<OriginalBlobInputTarget>& targets,
    resource::ScopedArtifactStorage& storage,
    facebook::velox::memory::MemoryPool* pool,
    uint64_t maximumRows, uint64_t maximumBytes,
    std::span<char> scratch,
    const std::function<void()>& requireCurrent,
    const std::function<void(uint32_t)>& start,
    const std::function<void(const RetainedBlobInputMember&)>& acknowledge);

}  // namespace pangrova::lance
