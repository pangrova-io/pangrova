// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>

namespace pangrova::text::bm25 {

// Retain the sparse postings normalization, arithmetic and contribution order.
inline double normalizedLength(double length, double b, double average_length) noexcept {
  return 1.0 - b + b * length / average_length;
}

inline void addTermContribution(double& score, double frequency, double idf,
    double k1, double normalization) noexcept {
  const double factor = k1 >= 1.0
      ? frequency * (1.0 + 1.0 / k1) / (frequency / k1 + normalization)
      : frequency * (k1 + 1.0) / (frequency + k1 * normalization);
  score += idf * factor;
}

namespace scoring_detail {

// Dense scoring has a deliberate throughput specialization of the same BM25
// equation. Preserve its original operation order where the direct arithmetic
// is well-defined; use the stable postings arithmetic outside that domain.
struct DenseFactors final {
  double numerator_scale;
  double length_scale;
  double length_bias;
};

inline bool directArithmeticFits(const DenseFactors& factors, double k1, double b,
    std::span<const double> term_idfs) noexcept {
  // Both dense integer arrays are nonnegative for a valid token-count input.
  // Check the full int32 domain, rather than relying on an empirical threshold.
  constexpr double kMaxCount = std::numeric_limits<int32_t>::max();
  const double largest_numerator = kMaxCount * factors.numerator_scale;
  const double largest_normalization = factors.length_bias + factors.length_scale * kMaxCount;
  const double largest_denominator = kMaxCount + k1 * largest_normalization;
  if (!std::isfinite(largest_numerator) || !std::isfinite(largest_denominator) ||
      (b > 0.0 && factors.length_scale < std::numeric_limits<double>::min())) {
    return false;
  }
  for (const double idf : term_idfs) {
    if (!std::isfinite(idf * largest_numerator)) return false;
  }

  return true;
}

inline bool denominatorAlwaysPositive(const DenseFactors& factors, double k1,
    std::span<const int32_t> document_lengths) noexcept {
  if (k1 * factors.length_bias > 0.0) return true;
  // For nonnegative integer lengths, checking zero is sufficient whenever
  // even length one proves a positive denominator.
  return k1 * (factors.length_bias + factors.length_scale) > 0.0 &&
      std::find(document_lengths.begin(), document_lengths.end(), 0) == document_lengths.end();
}

template <bool MayHaveZeroDenominator>
inline void accumulateDirect(std::span<const double> term_idfs,
    std::span<const int32_t> term_frequencies, std::span<const int32_t> document_lengths,
    double k1, const DenseFactors& factors, std::span<double> scores) noexcept {
  const size_t documents = document_lengths.size();
  for (size_t term = 0; term < term_idfs.size(); ++term) {
    const double idf = term_idfs[term];
    const auto row = term_frequencies.subspan(term * documents, documents);
    // Preserve contiguous term-major iteration; no allocation or branches in
    // the inner loop, so the compiler can vectorize the fast dense path.
    for (size_t document = 0; document < documents; ++document) {
      const double frequency = row[document];
      const double length = document_lengths[document];
      const double normalization = factors.length_bias + factors.length_scale * length;
      double denominator = frequency + k1 * normalization;
      if constexpr (MayHaveZeroDenominator) {
        // With nonnegative token counts, zero denominators can only occur
        // for absent terms. Keep the zero contribution finite.
        denominator = denominator == 0.0 ? 1.0 : denominator;
      }
      scores[document] += idf * (frequency * factors.numerator_scale) / denominator;
    }
  }
}

inline void accumulateStable(std::span<const double> term_idfs,
    std::span<const int32_t> term_frequencies, std::span<const int32_t> document_lengths,
    double k1, double b, double average_length, std::span<double> scores) noexcept {
  const size_t documents = document_lengths.size();
  for (size_t term = 0; term < term_idfs.size(); ++term) {
    const auto row = term_frequencies.subspan(term * documents, documents);
    for (size_t document = 0; document < documents; ++document) {
      const double frequency = row[document];
      if (frequency == 0.0) continue;
      addTermContribution(scores[document], frequency, term_idfs[term], k1,
          normalizedLength(document_lengths[document], b, average_length));
    }
  }
}

}  // namespace scoring_detail

// Accumulates a term-major dense batch into caller-owned initialized scores.
// Shapes and scoring parameters are validated by its request owner; inputs
// represent nonnegative token counts and finite IDFs. Dense and sparse
// evaluation implement the same equation but may round differently.
// Absent terms contribute zero, including a zero-length document at b=1.
inline void accumulateDenseBatchScores(std::span<const double> term_idfs,
    std::span<const int32_t> term_frequencies, std::span<const int32_t> document_lengths,
    double k1, double b, double average_length, std::span<double> scores) noexcept {
  if (document_lengths.empty() || term_idfs.empty()) return;
  const scoring_detail::DenseFactors factors{k1 + 1.0, b / average_length, 1.0 - b};
  if (scoring_detail::directArithmeticFits(factors, k1, b, term_idfs)) {
    if (scoring_detail::denominatorAlwaysPositive(factors, k1, document_lengths)) {
      scoring_detail::accumulateDirect<false>(
          term_idfs, term_frequencies, document_lengths, k1, factors, scores);
    } else {
      scoring_detail::accumulateDirect<true>(
          term_idfs, term_frequencies, document_lengths, k1, factors, scores);
    }
  } else {
    scoring_detail::accumulateStable(
        term_idfs, term_frequencies, document_lengths, k1, b, average_length, scores);
  }
}

}  // namespace pangrova::text::bm25
