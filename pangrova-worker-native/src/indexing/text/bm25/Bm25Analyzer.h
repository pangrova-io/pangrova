// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace pangrova::text::bm25 {

inline constexpr std::string_view kStandardAnalyzer = "standard-v1";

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

  static std::vector<std::string> tokenize(
      std::string_view text,
      std::string_view analyzer = kStandardAnalyzer);
};

}  // namespace pangrova::text::bm25
