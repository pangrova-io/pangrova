// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::text::bm25 {

inline constexpr std::string_view kStandardAnalyzer = "standard-v1";
using OwnedToken = std::basic_string<char, std::char_traits<char>, resource::OwnerAllocator<char>>;

/** Deterministic Unicode tokenizer shared by BM25 build and retrieval. */
class Bm25Analyzer final {
 public:
  // Emits each normalized token in source order. The callback may move it
  // into owned storage; otherwise the tokenizer reuses its buffer. A view
  // is valid only for the callback. Malformed input can throw after earlier
  // emissions, so callers that commit a document must stage until success.
  static void visitTokens(
      std::string_view text,
      const std::function<void(std::string&&)>& visitor,
      std::string_view analyzer = kStandardAnalyzer);

  // Live construction retains normalized bytes in the caller's task
  // owner. It may consume a distinct token and reuse the buffer otherwise.
  static void visitOwnedTokens(
      std::string_view text, const std::function<void(OwnedToken&&)>& visitor,
      resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint,
      std::string_view analyzer = kStandardAnalyzer);

  static std::vector<std::string> tokenize(
      std::string_view text,
      std::string_view analyzer = kStandardAnalyzer);
};

}  // namespace pangrova::text::bm25
