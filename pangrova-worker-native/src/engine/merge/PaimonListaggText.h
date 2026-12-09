// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::merge {

// Paimon 2.1.1 FieldListaggAgg uses StringUtils.isBlank backed by
// Java Character.isWhitespace, not locale whitespace or every Unicode
// separator. In particular NBSP, figure space and narrow NBSP are text.
inline bool isListaggBlank(std::string_view value) {
  constexpr std::array<std::string_view, 15> whitespace{
      "\xE1\x9A\x80",
      "\xE2\x80\x80", "\xE2\x80\x81", "\xE2\x80\x82", "\xE2\x80\x83",
      "\xE2\x80\x84", "\xE2\x80\x85", "\xE2\x80\x86", "\xE2\x80\x88",
      "\xE2\x80\x89", "\xE2\x80\x8A", "\xE2\x80\xA8", "\xE2\x80\xA9",
      "\xE2\x81\x9F", "\xE3\x80\x80"};
  while (!value.empty()) {
    auto first = static_cast<unsigned char>(value.front());
    if (first == 0x20 || (first >= 9 && first <= 13) || (first >= 0x1c && first <= 0x1f)) {
      value.remove_prefix(1);
    } else {
      const auto found = std::find_if(whitespace.begin(), whitespace.end(),
          [&](auto codepoint) { return value.starts_with(codepoint); });
      if (found == whitespace.end()) return false;
      value.remove_prefix(found->size());
    }
  }
  return true;
}

enum class ListaggAction { IGNORE, REPLACE, APPEND };

inline ListaggAction listaggAction(
    std::optional<std::string_view> previous, std::string_view source) {
  if (isListaggBlank(source)) return ListaggAction::IGNORE;
  if (!previous || isListaggBlank(*previous)) return ListaggAction::REPLACE;
  return ListaggAction::APPEND;
}

/** One key's chronological LISTAGG text, charged to its executing leaf pool.
 * Raw DELETE initialization remains distinct from an ordinary aggregate input. */
class ListaggAccumulator final {
 public:
  explicit ListaggAccumulator(resource::OwnerMemoryResource& owner)
      : value_(resource::OwnerAllocator<char>(&owner)) {}

  std::optional<std::string_view> value() const {
    if (!present_) return std::nullopt;
    return std::string_view(value_.data(), value_.size());
  }

  void resetRaw(std::optional<std::string_view> source) {
    if (!source) {
      value_.clear();
      present_ = false;
      return;
    }
    requireLength(source->size());
    value_.assign(source->data(), source->size());
    present_ = true;
  }

  void add(std::optional<std::string_view> source) {
    if (!source) return;
    switch (listaggAction(value(), *source)) {
      case ListaggAction::IGNORE:
        return;
      case ListaggAction::REPLACE:
        resetRaw(source);
        return;
      case ListaggAction::APPEND:
        // StringView's physical length is a signed 32-bit value. Do not
        // allocate or form a narrowing length beyond that representation.
        if (value_.size() == kMaxTextBytes ||
            source->size() > kMaxTextBytes - value_.size() - 1) {
          throw std::length_error("Paimon LISTAGG exceeds native string length");
        }
        value_.push_back(',');
        value_.append(source->data(), source->size());
        return;
    }
  }

  void release() {
    Text empty(value_.get_allocator());
    value_.swap(empty);
    present_ = false;
  }

 private:
  using Text = std::basic_string<char, std::char_traits<char>, resource::OwnerAllocator<char>>;
  static constexpr size_t kMaxTextBytes = std::numeric_limits<int32_t>::max();

  static void requireLength(size_t bytes) {
    if (bytes > kMaxTextBytes) throw std::length_error("Paimon LISTAGG exceeds native string length");
  }

  Text value_;
  bool present_{false};
};

}  // namespace pangrova::merge
