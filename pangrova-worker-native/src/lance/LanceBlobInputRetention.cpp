// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#include "lance/LanceBlobInputRetention.h"

#include "lance/LanceBlobInputLimits.h"

#include <fstream>
#include <stdexcept>
#include <unordered_set>

namespace pangrova::lance {

std::vector<RetainedBlobInputMember> retainOriginalBlobInput(
    const std::vector<artifact::TabularRangeFile>& original,
    const std::vector<OriginalBlobInputTarget>& targets,
    resource::ScopedArtifactStorage& storage,
    facebook::velox::memory::MemoryPool* pool,
    uint64_t maximumRows, uint64_t maximumBytes, std::span<char> scratch,
    const std::function<void()>& requireCurrent,
    const std::function<void(uint32_t)>& start,
    const std::function<void(const RetainedBlobInputMember&)>& acknowledge) {
  if (original.empty() || original.size() > blob_input::kMaxInputs ||
      original.size() != targets.size() ||
      maximumRows == 0 || maximumRows > blob_input::kMaxRows ||
      maximumBytes == 0 || maximumBytes > blob_input::kMaxInputBytes ||
      scratch.empty() || scratch.size() > 64 * 1024 ||
      !requireCurrent || !start || !acknowledge) {
    throw std::invalid_argument("Original Blob retention requires its allocated cohort and resource grants");
  }
  // Validate the complete metadata cohort before sending its first member.
  uint64_t rows = 0;
  uint64_t bytes = 0;
  std::unordered_set<std::string> ids;
  std::unordered_set<std::string> paths;
  std::unordered_set<std::string> uris;
  for (size_t ordinal = 0; ordinal < original.size(); ++ordinal) {
    const auto& member = original[ordinal];
    const auto& target = targets[ordinal];
    if (member.local_path.empty() || !paths.emplace(member.local_path).second ||
        member.sha256.size() != 32 || member.row_count == 0 ||
        member.start_row != 0 || member.stop_row != member.row_count ||
        member.row_count > maximumRows - rows || member.size_bytes == 0 ||
        member.size_bytes > maximumBytes - bytes ||
        target.objectId.empty() || !ids.emplace(target.objectId).second ||
        resource::artifactObjectProviderForUri(target.uri) != storage.provider() ||
        !uris.emplace(target.uri).second) {
      throw std::invalid_argument("Original Blob retention differs from its allocated ordered cohort");
    }
    rows += member.row_count;
    bytes += member.size_bytes;
  }
  std::vector<RetainedBlobInputMember> members;
  members.reserve(original.size());
  for (size_t ordinal = 0; ordinal < original.size(); ++ordinal) {
    requireCurrent();
    const auto& member = original[ordinal];
    const auto& target = targets[ordinal];
    // The same open local stream is inspected, rewound and sent to the
    // scoped provider; the originally sealed byte identity is immutable.
    std::ifstream source(member.local_path, std::ios::binary);
    const auto draft = resource::ArtifactObjectDraft::inspectReserved(source, target.uri,
        {member.sha256, member.size_bytes}, scratch, requireCurrent);
    requireCurrent();
    start(static_cast<uint32_t>(ordinal));
    auto revision = storage.putVersionedFile(source, draft, pool, requireCurrent);
    // Persist the original ACK before another liveness check. Only the real
    // durable owner is entitled to resolve an ambiguous/failed write.
    RetainedBlobInputMember result{target.objectId, static_cast<uint32_t>(ordinal),
        member.row_count, std::move(revision)};
    acknowledge(result);
    members.emplace_back(std::move(result));
  }
  requireCurrent();
  return members;
}

}  // namespace pangrova::lance
