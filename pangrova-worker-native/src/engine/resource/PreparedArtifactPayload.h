// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <stdexcept>
#include <utility>

#include "engine/resource/ArtifactObjectDraft.h"
#include "engine/resource/RetainedPoolBuffer.h"

namespace pangrova::resource {

// The current qualified single-PUT path has a bounded actual payload. This
// limit is independent of the originating SDK, format and storage provider.
// Larger original members require separately qualified streaming publication.
inline constexpr uint64_t kMaximumPreparedArtifactBytes = 64ULL * 1024 * 1024;
inline constexpr size_t kPreparedArtifactReadWindowBytes = 64 * 1024;

// Materialize the already opened, borrowed source once into its real task
// allocation. Both exact provider implementations consume the same verified
// content identity. No provider I/O or durable publication occurs here.
template <typename Pool>
std::unique_ptr<RetainedPoolBuffer<Pool>> prepareArtifactPayload(std::istream& source,
    const ArtifactObjectDraft& draft, std::shared_ptr<Pool> pool,
    const std::function<void()>& checkpoint = {}) {
  const auto& expected = draft.content();
  if (!pool || expected.size == 0 || expected.size > kMaximumPreparedArtifactBytes ||
      expected.sha256.size() != 32) {
    throw std::runtime_error("Scoped artifact PUT exceeds bounded Native payload");
  }
  if (checkpoint) checkpoint();
  auto owner = std::make_unique<RetainedPoolBuffer<Pool>>(std::move(pool), expected.size);
  ExactFilePayloadReader reader(source, expected);
  // Fill the final provider allocation directly, with no intermediate copy.
  // Liveness checks remain bounded during local/SDK reads and digest work.
  std::span<char> remaining(owner->data(), owner->size());
  while (!remaining.empty()) {
    if (checkpoint) checkpoint();
    const auto bytes = reader.readNext(remaining.first(std::min(remaining.size(), kPreparedArtifactReadWindowBytes)));
    remaining = remaining.subspan(bytes.size());
  }
  reader.finish();
  if (checkpoint) checkpoint();
  return owner;
}

// Transfers precisely the original pool allocation to a joined ABI operation.
// Its invoked release callback has the same ownership as the C++ unique owner.
template <typename Pool>
void releasePreparedArtifactPayload(void* context) noexcept {
  RetainedPoolBuffer<Pool>::release(nullptr, context);
}

}  // namespace pangrova::resource
