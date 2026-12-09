// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <array>
#include <optional>
#include <string_view>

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

}  // namespace pangrova::merge
