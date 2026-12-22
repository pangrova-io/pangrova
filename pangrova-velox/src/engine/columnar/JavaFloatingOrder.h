// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cmath>
#include <type_traits>

namespace pangrova::columnar {

// Canonical ordering of Java Float/Double values used by both stored
// B-tree pages and Paimon SDK MIN/MAX. SQL predicate equality can have a
// different contract and must not use this ordering as a replacement.
template <typename T>
int compareJavaFloating(T left, T right) {
  static_assert(std::is_same_v<T, float> || std::is_same_v<T, double>);
  if (std::isnan(left)) return std::isnan(right) ? 0 : 1;
  if (std::isnan(right)) return -1;
  if (left == right) {
    if (left == T{0} && std::signbit(left) != std::signbit(right)) {
      return std::signbit(left) ? -1 : 1;
    }
    return 0;
  }
  return left < right ? -1 : 1;
}

}  // namespace pangrova::columnar
