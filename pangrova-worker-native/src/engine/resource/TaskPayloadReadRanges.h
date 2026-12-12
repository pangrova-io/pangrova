// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstring>
#include <span>
#include <stdexcept>

#include "engine/resource/ExactRangePlan.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::resource {

// Fill an already owned contiguous payload using bounded joined backend reads.
// The caller reserves the operation's complete payload (or vector) exactly
// once; each actual call contributes its own observed bytes. Some ReadFile
// implementations return a view rather than filling the supplied destination.
template <typename Read, typename Checkpoint>
void readBoundedTaskPayload(uint64_t offset, std::span<char> destination,
    TaskObjectReadBudget::Attempt& attempt, Read&& read, Checkpoint&& checkpoint) {
  forEachBoundedReadRange(offset, destination.size(), [&](uint64_t start, uint64_t count) {
    checkpoint();
    const auto window = destination.subspan(static_cast<size_t>(start - offset), static_cast<size_t>(count));
    attempt.startCall();
    const auto observed = read(start, window);
    attempt.completeCall(observed.size());
    if (observed.size() != count || !observed.data()) {
      throw std::runtime_error("Task backend returned a truncated admitted region");
    }
    if (observed.data() != window.data()) std::memmove(window.data(), observed.data(), observed.size());
    checkpoint();
  });
}

}  // namespace pangrova::resource
