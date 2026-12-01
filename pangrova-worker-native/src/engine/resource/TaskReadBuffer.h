// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "engine/resource/RetainedPoolBuffer.h"

#include <folly/io/IOBuf.h>
#include <sys/uio.h>

#include "velox/common/memory/MemoryPool.h"

namespace pangrova::resource {

using TaskReadBuffer = RetainedPoolBuffer<facebook::velox::memory::MemoryPool>;

inline std::unique_ptr<folly::IOBuf> takeTaskReadBuffer(std::unique_ptr<TaskReadBuffer> owner) {
  // Use the existing out-of-line Folly ownership bridge. On construction
  // failure the unique owner still releases the actual pool allocation.
  const iovec view{owner->data(), owner->size()};
  auto result = folly::IOBuf::takeOwnershipIov(&view, 1, &TaskReadBuffer::release, owner.get(), false);
  if (!result) throw std::runtime_error("Cannot retain task read buffer");
  owner.release();
  return result;
}

}  // namespace pangrova::resource
