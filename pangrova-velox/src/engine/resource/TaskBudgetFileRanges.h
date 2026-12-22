// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <ios>
#include <limits>

#include "engine/resource/FileContentIdentity.h"
#include "engine/resource/TaskObjectReadBudget.h"

namespace pangrova::resource {

inline void requireFileRangeCopyInputs(const FileContentIdentity& expected, std::span<char> scratch,
    const std::function<std::string_view(uint64_t, std::span<char>)>& read,
    const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
  if (scratch.empty() || scratch.size() > static_cast<size_t>(std::numeric_limits<std::streamsize>::max())
      || expected.sha256.size() != 32 || !read || !consume || !checkpoint) {
    throw std::invalid_argument("Admitted file range copy requires an exact identity, scratch and owner");
  }
}

// Whole-file materialization and verification have one prospective task
// reservation, but still count each joined physical request and returned byte.
// The owner can be admitted before a prerequisite mutation, then consumed
// exactly once. No partial or cancelled operation refunds its admitted range.
inline void copyReservedFileRanges(const FileContentIdentity& expected,
    std::span<char> scratch, TaskObjectReadBudget& budget, TaskObjectReadBudget::Attempt& operation,
    const std::function<std::string_view(uint64_t, std::span<char>)>& read,
    const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
  requireFileRangeCopyInputs(expected, scratch, read, consume, checkpoint);
  operation.requireUnusedPayloadReservation(budget, expected.size);
  const auto requireCurrent = [&] {
    checkpoint();
    if (budget.stopped()) throw ObjectReadRejected(ObjectReadRejected::Reason::CANCELLED);
  };
  copyExactFileRanges(expected, scratch,
      [&](uint64_t offset, std::span<char> window) {
        operation.startCall();
        const auto returned = read(offset, window);
        operation.completeCall(returned.size());
        return returned;
      }, consume, requireCurrent);
}

inline void copyAdmittedFileRanges(const FileContentIdentity& expected,
    std::span<char> scratch, TaskObjectReadBudget& budget,
    const std::function<std::string_view(uint64_t, std::span<char>)>& read,
    const std::function<void(std::string_view)>& consume, const std::function<void()>& checkpoint) {
  requireFileRangeCopyInputs(expected, scratch, read, consume, checkpoint);
  checkpoint();
  auto operation = budget.begin(expected.size);
  copyReservedFileRanges(expected, scratch, budget, operation, read, consume, checkpoint);
}

}  // namespace pangrova::resource
