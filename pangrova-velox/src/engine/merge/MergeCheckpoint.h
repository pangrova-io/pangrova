// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <functional>

namespace pangrova::merge {

// A live query provides its existing cancellation observation. Standalone
// readers may run without one. The callback never owns the task.
using MergeCheckpoint = std::function<void()>;
inline constexpr size_t kMergeCheckpointInterval = 64;
inline void mergeCheckpointAt(size_t index, const MergeCheckpoint& checkpoint) {
  if (index % kMergeCheckpointInterval == 0) checkpoint();
}

}  // namespace pangrova::merge
