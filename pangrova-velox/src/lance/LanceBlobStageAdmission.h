// Copyright (c) Pangrova contributors. Licensed under the Apache License, Version 2.0.
#pragma once

#include "lance/LanceBlobStageTransfer.h"

#include <algorithm>

namespace pangrova::lance::detail {
inline constexpr size_t kMaxMemberPathBytes = 1024;

// SDK spill ledger: at most 256 DATA/MEDIA plus two original metadata objects and one segment manifest.
inline bool validMemberCount(size_t count) { return count >= 3 && count <= 259; }

// Bound used by both currently available versioned native transports. An
// oversized SDK member must not consume an irreversible START.
inline constexpr uint64_t kMaxSinglePut = 64ULL * 1024 * 1024;

inline void requireMemberPath(std::string_view path) {
  if (path.empty() || path.size() > kMaxMemberPathBytes || path.starts_with('/') || path.ends_with('/') ||
      path.find_first_of("\\%?#") != std::string_view::npos ||
      std::any_of(path.begin(), path.end(), [](unsigned char ch) { return ch < 32 || ch == 127; })) {
    throw std::invalid_argument("Invalid SDK member path");
  }
  size_t start = 0;
  while (start < path.size()) {
    const auto end = path.find('/', start);
    const auto segment = path.substr(start, end == std::string_view::npos ? end : end - start);
    if (segment.empty() || segment == "." || segment == "..") throw std::invalid_argument("Invalid SDK member path");
    if (end == std::string_view::npos) break;
    start = end + 1;
  }
}

inline void requireTransferableInventory(std::span<const SealedBlobMember> members, uint64_t declaredTotal) {
  if (!validMemberCount(members.size())) throw std::runtime_error("Invalid sealed managed Blob member count");
  uint64_t total = 0;
  size_t segmentManifests = 0;
  for (const auto& member : members) {
    requireMemberPath(member.relativePath);
    if (member.role < 1 || member.role > 5 || member.content.sha256.size() != 32 ||
        !member.content.size || member.content.size > kMaxSinglePut) {
      throw std::runtime_error("Sealed managed Blob member exceeds original transfer contract");
    }
    if (member.role == 5) {
      ++segmentManifests;
      if (!member.relativePath.starts_with("_pangrova/blob-segments/") || member.content.size > 1024) {
        throw std::runtime_error("Invalid original segment manifest");
      }
    }
    total += member.content.size;  // At most 258 original members plus one metadata sidecar.
  }
  if (segmentManifests > 1 || members.size() - segmentManifests > 258 || total != declaredTotal) {
    throw std::runtime_error("Sealed managed Blob inventory size changed");
  }
}
}  // namespace pangrova::lance::detail
