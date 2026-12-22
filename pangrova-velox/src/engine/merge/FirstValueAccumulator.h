// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

namespace pangrova::merge {

// The SDK first-value aggregators remember whether a value was initialized.
// DELETE reset replaces the raw value row, but does not reset this state.
// The owner resets it only when starting a different primary key.
class FirstValueAccumulator final {
 public:
  bool accept(bool includeNull, bool sourceIsNull) {
    if (initialized_ || (!includeNull && sourceIsNull)) return false;
    initialized_ = true;
    return true;
  }

 private:
  bool initialized_{false};
};

}  // namespace pangrova::merge
