// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace pangrova::velox {

/**
 * Task-local, injective, order-preserving physical retrieval tuple key.
 *
 * Native TopN compares three nonempty VARCHAR channels lexically, followed
 * by a nonnegative BIGINT row position. Length prefixes cannot preserve that
 * ordering for strings of different lengths. Escape embedded zero bytes and
 * terminate each component below every encoded continuation; then append the
 * fixed-width position in big-endian order. This key is not a wire or
 * persistent artifact representation.
 */
template <typename String = std::string>
class PhysicalRowKeyEncoder final {
 public:
  PhysicalRowKeyEncoder() = default;
  explicit PhysicalRowKeyEncoder(const typename String::allocator_type& allocator) : encoded_(allocator) {}

  void appendText(std::string_view value) {
    if (fields_ >= 3 || value.empty()) {
      throw std::invalid_argument("Physical row key requires three nonempty text fields");
    }
    size_t begin = 0;
    for (size_t zero = value.find('\0'); zero != std::string_view::npos;
         zero = value.find('\0', begin)) {
      encoded_.append(value.substr(begin, zero - begin));
      encoded_.append("\0\1", 2);
      begin = zero + 1;
    }
    encoded_.append(value.substr(begin));
    encoded_.append("\0\0", 2);
    ++fields_;
  }

  String finish(uint64_t position) && {
    if (fields_ != 3 || position > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      throw std::invalid_argument("Physical row key requires a complete signed row position");
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
      encoded_.push_back(static_cast<char>((position >> shift) & 0xffU));
    }
    ++fields_;
    return std::move(encoded_);
  }

 private:
  String encoded_;
  size_t fields_{0};
};

}  // namespace pangrova::velox
