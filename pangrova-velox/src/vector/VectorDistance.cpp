// VectorDistance: SIMD-optimized distance functions for vector similarity search.
//
// Compile-time SIMD dispatch hierarchy:
//   AVX-512F (#ifdef __AVX512F__)  — 16 floats per iteration
//   AVX2     (#ifdef __AVX2__)     — 8 floats per iteration
//   NEON     (#ifdef __ARM_NEON)   — 4 floats per iteration
//   Scalar   (fallback)            — 1 float per iteration
//
// FLOAT32 coordinates are widened before subtraction and multiplication.
// Squaring or accumulating in FLOAT32 can overflow or underflow even for
// finite coordinates whose distances are exactly representable in DOUBLE.

#include "vector/VectorDistance.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <stdexcept>

#ifdef __AVX512F__
#include <immintrin.h>
#elif defined(__AVX2__)
#include <immintrin.h>
#elif defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace pangrova::vector {
namespace {

void requireFiniteElements(double left, double right) {
  if (!std::isfinite(left) || !std::isfinite(right)) {
    throw std::invalid_argument("Vector distance requires finite elements");
  }
}

double requireFiniteResult(double value) {
  if (!std::isfinite(value)) {
    throw std::overflow_error("Vector distance result exceeds DOUBLE range");
  }
  return value;
}

// A binary64 product is an integer multiple of 2^-2148. Its significand
// occupies at most 4196 bits; another 64 bits covers any size_t dimension.
// Separate positive and negative sums allow exact cancellation without an
// overflowing floating-point intermediate or a heap allocation.
class ExactDotAccumulator {
 public:
  void add(double left, double right) {
    requireFiniteElements(left, right);
    const auto leftBits = std::bit_cast<uint64_t>(left);
    const auto rightBits = std::bit_cast<uint64_t>(right);
    const uint64_t leftMantissa = mantissa(leftBits);
    const uint64_t rightMantissa = mantissa(rightBits);
    if (leftMantissa == 0 || rightMantissa == 0) {
      return;
    }
    const __uint128_t product =
        static_cast<__uint128_t>(leftMantissa) * rightMantissa;
    const int shift = exponent(leftBits) + exponent(rightBits) + 2148;
    const size_t word = shift / 64;
    const int offset = shift % 64;
    auto& sum = ((leftBits ^ rightBits) >> 63) ? negative_ : positive_;
    const auto low = static_cast<uint64_t>(product);
    const auto high = static_cast<uint64_t>(product >> 64);
    addWord(sum, word, low << offset);
    if (offset == 0) {
      addWord(sum, word + 1, high);
    } else {
      addWord(sum, word + 1, (high << offset) | (low >> (64 - offset)));
      addWord(sum, word + 2, high >> (64 - offset));
    }
  }

  double negativeDot() const {
    const bool negative = larger(negative_, positive_);
    const auto& large = negative ? negative_ : positive_;
    const auto& small = negative ? positive_ : negative_;
    Words magnitude{};
    uint64_t borrow = 0;
    for (size_t i = 0; i < magnitude.size(); ++i) {
      magnitude[i] = large[i] - small[i] - borrow;
      borrow = large[i] < small[i] || (borrow && large[i] == small[i]);
    }
    const double result = roundedMagnitude(magnitude);
    return negative ? result : -result;
  }

 private:
  static_assert(std::numeric_limits<double>::is_iec559 &&
                std::numeric_limits<double>::digits == 53 &&
                sizeof(double) == sizeof(uint64_t));
  using Words = std::array<uint64_t, 68>;

  static uint64_t mantissa(uint64_t bits) {
    const uint64_t fraction = bits & ((uint64_t{1} << 52) - 1);
    return ((bits >> 52) & 0x7ff) == 0
        ? fraction : fraction | (uint64_t{1} << 52);
  }

  static int exponent(uint64_t bits) {
    const int encoded = static_cast<int>((bits >> 52) & 0x7ff);
    return encoded == 0 ? -1074 : encoded - 1075;
  }

  static void addWord(Words& sum, size_t index, uint64_t value) {
    while (value != 0) {
      const auto previous = sum[index];
      sum[index] += value;
      value = sum[index] < previous ? 1 : 0;
      ++index;
    }
  }

  static bool larger(const Words& left, const Words& right) {
    for (size_t i = left.size(); i > 0; --i) {
      if (left[i - 1] != right[i - 1]) {
        return left[i - 1] > right[i - 1];
      }
    }
    return false;
  }

  static double roundedMagnitude(const Words& magnitude) {
    size_t used = magnitude.size();
    while (used > 0 && magnitude[used - 1] == 0) {
      --used;
    }
    if (used == 0) {
      return 0.0;
    }
    const int top = static_cast<int>((used - 1) * 64 +
        63 - std::countl_zero(magnitude[used - 1]));
    if (top > 3171) {
      throw std::overflow_error("Vector distance result exceeds DOUBLE range");
    }
    // Normal results retain 53 bits. Subnormals round in units of 2^-1074.
    const int shift = std::max(top - 52, 1074);
    const size_t word = shift / 64;
    const int offset = shift % 64;
    uint64_t significand = magnitude[word] >> offset;
    if (offset != 0) {
      significand |= magnitude[word + 1] << (64 - offset);
    }
    const size_t halfWord = (shift - 1) / 64;
    const int halfOffset = (shift - 1) % 64;
    const bool guard = ((magnitude[halfWord] >> halfOffset) & 1) != 0;
    bool sticky = (magnitude[halfWord] &
                   ((uint64_t{1} << halfOffset) - 1)) != 0;
    for (size_t i = 0; i < halfWord; ++i) {
      sticky = sticky || magnitude[i] != 0;
    }
    if (guard && (sticky || (significand & 1))) {
      ++significand;
    }
    return requireFiniteResult(std::ldexp(
        static_cast<double>(significand), shift - 2148));
  }

  Words positive_{};
  Words negative_{};
};

double exactInnerProduct(const double* a, const double* b, size_t dimension) {
  ExactDotAccumulator accumulator;
  for (size_t i = 0; i < dimension; ++i) {
    accumulator.add(a[i], b[i]);
  }
  return accumulator.negativeDot();
}

bool addCompensated(double value, double& sum, double& error) {
  const double next = sum + value;
  if (!std::isfinite(next)) {
    return false;
  }
  error += std::abs(sum) >= std::abs(value)
      ? (sum - next) + value : (value - next) + sum;
  sum = next;
  return std::isfinite(error);
}

// =============================================================================
// Scalar fallback implementations
// =============================================================================
#if !defined(__AVX512F__) && !defined(__AVX2__) && \
    !(defined(__ARM_NEON) && defined(__aarch64__))

double l2DistanceScalar(const float* a, const float* b, size_t dimension) {
  double sum = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    double diff = static_cast<double>(a[i]) - static_cast<double>(b[i]);
    sum += diff * diff;
  }
  return std::sqrt(sum);
}

double cosineDistanceScalar(const float* a, const float* b, size_t dimension) {
  double dot = 0.0;
  double normA = 0.0;
  double normB = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    double ai = static_cast<double>(a[i]);
    double bi = static_cast<double>(b[i]);
    dot += ai * bi;
    normA += ai * ai;
    normB += bi * bi;
  }
  if (normA == 0.0 || normB == 0.0) {
    return 1.0;
  }
  double similarity = dot / (std::sqrt(normA) * std::sqrt(normB));
  // Clamp to [-1, 1] to guard against floating-point drift.
  similarity = std::max(-1.0, std::min(1.0, similarity));
  return 1.0 - similarity;
}

double innerProductScalar(const float* a, const float* b, size_t dimension) {
  double dot = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    dot += static_cast<double>(a[i]) * static_cast<double>(b[i]);
  }
  return -dot;
}

#endif

// =============================================================================
// Widened SIMD kernels. Independent accumulators avoid a serial FMA
// dependency; L2 and dot use four vectors, cosine uses two per statistic.
// =============================================================================
#if defined(__AVX512F__)
using WideLane = __m512d;
constexpr size_t kWideLanes = 8;
inline WideLane zeroLane() { return _mm512_setzero_pd(); }
inline WideLane loadWide(const float* p) { return _mm512_cvtps_pd(_mm256_loadu_ps(p)); }
inline WideLane subtract(WideLane a, WideLane b) { return _mm512_sub_pd(a, b); }
inline WideLane add(WideLane a, WideLane b) { return _mm512_add_pd(a, b); }
inline WideLane multiplyAdd(WideLane a, WideLane b, WideLane sum) {
  return _mm512_fmadd_pd(a, b, sum);
}
inline double horizontal(WideLane a) { return _mm512_reduce_add_pd(a); }
#elif defined(__AVX2__)
using WideLane = __m256d;
constexpr size_t kWideLanes = 4;
inline WideLane zeroLane() { return _mm256_setzero_pd(); }
inline WideLane loadWide(const float* p) { return _mm256_cvtps_pd(_mm_loadu_ps(p)); }
inline WideLane subtract(WideLane a, WideLane b) { return _mm256_sub_pd(a, b); }
inline WideLane add(WideLane a, WideLane b) { return _mm256_add_pd(a, b); }
inline WideLane multiplyAdd(WideLane a, WideLane b, WideLane sum) {
  return _mm256_fmadd_pd(a, b, sum);
}
inline double horizontal(WideLane a) {
  const auto pair = _mm_add_pd(_mm256_castpd256_pd128(a), _mm256_extractf128_pd(a, 1));
  return _mm_cvtsd_f64(_mm_add_sd(pair, _mm_unpackhi_pd(pair, pair)));
}
#elif defined(__ARM_NEON) && defined(__aarch64__)
using WideLane = float64x2_t;
constexpr size_t kWideLanes = 2;
inline WideLane zeroLane() { return vdupq_n_f64(0.0); }
inline WideLane loadWide(const float* p) { return vcvt_f64_f32(vld1_f32(p)); }
inline WideLane subtract(WideLane a, WideLane b) { return vsubq_f64(a, b); }
inline WideLane add(WideLane a, WideLane b) { return vaddq_f64(a, b); }
inline WideLane multiplyAdd(WideLane a, WideLane b, WideLane sum) {
  return vfmaq_f64(sum, a, b);
}
inline double horizontal(WideLane a) { return vaddvq_f64(a); }
#endif

#if defined(__AVX512F__) || defined(__AVX2__) || \
    (defined(__ARM_NEON) && defined(__aarch64__))
double l2DistanceSimd(const float* a, const float* b, size_t dimension) {
  auto sum0 = zeroLane();
  auto sum1 = zeroLane();
  auto sum2 = zeroLane();
  auto sum3 = zeroLane();
  size_t i = 0;
  for (; dimension - i >= 4 * kWideLanes; i += 4 * kWideLanes) {
    const auto diff0 = subtract(loadWide(a + i), loadWide(b + i));
    const auto diff1 = subtract(loadWide(a + i + kWideLanes), loadWide(b + i + kWideLanes));
    const auto diff2 = subtract(loadWide(a + i + 2 * kWideLanes), loadWide(b + i + 2 * kWideLanes));
    const auto diff3 = subtract(loadWide(a + i + 3 * kWideLanes), loadWide(b + i + 3 * kWideLanes));
    sum0 = multiplyAdd(diff0, diff0, sum0);
    sum1 = multiplyAdd(diff1, diff1, sum1);
    sum2 = multiplyAdd(diff2, diff2, sum2);
    sum3 = multiplyAdd(diff3, diff3, sum3);
  }
  for (; dimension - i >= 2 * kWideLanes; i += 2 * kWideLanes) {
    const auto diff0 = subtract(loadWide(a + i), loadWide(b + i));
    const auto diff1 = subtract(loadWide(a + i + kWideLanes), loadWide(b + i + kWideLanes));
    sum0 = multiplyAdd(diff0, diff0, sum0);
    sum1 = multiplyAdd(diff1, diff1, sum1);
  }
  if (dimension - i >= kWideLanes) {
    const auto diff = subtract(loadWide(a + i), loadWide(b + i));
    sum0 = multiplyAdd(diff, diff, sum0);
    i += kWideLanes;
  }
  double result = horizontal(add(add(sum0, sum1), add(sum2, sum3)));
  for (; i < dimension; ++i) {
    const double diff = static_cast<double>(a[i]) - static_cast<double>(b[i]);
    result += diff * diff;
  }
  return std::sqrt(result);
}

double cosineDistanceSimd(const float* a, const float* b, size_t dimension) {
  auto dot0 = zeroLane();
  auto dot1 = zeroLane();
  auto normA0 = zeroLane();
  auto normA1 = zeroLane();
  auto normB0 = zeroLane();
  auto normB1 = zeroLane();
  const auto accumulate = [&](size_t position, WideLane& dot, WideLane& normA, WideLane& normB) {
    const auto va = loadWide(a + position);
    const auto vb = loadWide(b + position);
    dot = multiplyAdd(va, vb, dot);
    normA = multiplyAdd(va, va, normA);
    normB = multiplyAdd(vb, vb, normB);
  };
  size_t i = 0;
  for (; dimension - i >= 2 * kWideLanes; i += 2 * kWideLanes) {
    accumulate(i, dot0, normA0, normB0);
    accumulate(i + kWideLanes, dot1, normA1, normB1);
  }
  if (dimension - i >= kWideLanes) {
    accumulate(i, dot0, normA0, normB0);
    i += kWideLanes;
  }
  double dot = horizontal(add(dot0, dot1));
  double normA = horizontal(add(normA0, normA1));
  double normB = horizontal(add(normB0, normB1));
  for (; i < dimension; ++i) {
    const double ai = a[i];
    const double bi = b[i];
    dot += ai * bi;
    normA += ai * ai;
    normB += bi * bi;
  }
  if (normA == 0.0 || normB == 0.0) {
    return 1.0;
  }
  const double similarity = dot / (std::sqrt(normA) * std::sqrt(normB));
  return 1.0 - std::max(-1.0, std::min(1.0, similarity));
}

double innerProductSimd(const float* a, const float* b, size_t dimension) {
  auto dot0 = zeroLane();
  auto dot1 = zeroLane();
  auto dot2 = zeroLane();
  auto dot3 = zeroLane();
  size_t i = 0;
  for (; dimension - i >= 4 * kWideLanes; i += 4 * kWideLanes) {
    dot0 = multiplyAdd(loadWide(a + i), loadWide(b + i), dot0);
    dot1 = multiplyAdd(loadWide(a + i + kWideLanes), loadWide(b + i + kWideLanes), dot1);
    dot2 = multiplyAdd(loadWide(a + i + 2 * kWideLanes), loadWide(b + i + 2 * kWideLanes), dot2);
    dot3 = multiplyAdd(loadWide(a + i + 3 * kWideLanes), loadWide(b + i + 3 * kWideLanes), dot3);
  }
  for (; dimension - i >= 2 * kWideLanes; i += 2 * kWideLanes) {
    dot0 = multiplyAdd(loadWide(a + i), loadWide(b + i), dot0);
    dot1 = multiplyAdd(loadWide(a + i + kWideLanes), loadWide(b + i + kWideLanes), dot1);
  }
  if (dimension - i >= kWideLanes) {
    dot0 = multiplyAdd(loadWide(a + i), loadWide(b + i), dot0);
    i += kWideLanes;
  }
  double dot = horizontal(add(add(dot0, dot1), add(dot2, dot3)));
  for (; i < dimension; ++i) {
    dot += static_cast<double>(a[i]) * static_cast<double>(b[i]);
  }
  return -dot;
}
#endif

}  // namespace

// =============================================================================
// Public API — dispatch to best available SIMD implementation
// =============================================================================

double l2Distance(const float* a, const float* b, size_t dimension) {
#if defined(__AVX512F__) || defined(__AVX2__) || \
    (defined(__ARM_NEON) && defined(__aarch64__))
  return l2DistanceSimd(a, b, dimension);
#else
  return l2DistanceScalar(a, b, dimension);
#endif
}

double cosineDistance(const float* a, const float* b, size_t dimension) {
#if defined(__AVX512F__) || defined(__AVX2__) || \
    (defined(__ARM_NEON) && defined(__aarch64__))
  return cosineDistanceSimd(a, b, dimension);
#else
  return cosineDistanceScalar(a, b, dimension);
#endif
}

double innerProduct(const float* a, const float* b, size_t dimension) {
#if defined(__AVX512F__) || defined(__AVX2__) || \
    (defined(__ARM_NEON) && defined(__aarch64__))
  return innerProductSimd(a, b, dimension);
#else
  return innerProductScalar(a, b, dimension);
#endif
}

// The DOUBLE VECTOR path never rounds stored values to float32. Scaling before
// squaring keeps finite norms representable across the full DOUBLE exponent
// range. The accumulation loops remain allocation-free and vectorizable.
double l2Distance(const double* a, const double* b, size_t dimension) {
  double scale = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    requireFiniteElements(a[i], b[i]);
    const double difference = requireFiniteResult(a[i] - b[i]);
    scale = std::max(scale, std::abs(difference));
  }
  if (scale == 0.0) {
    return 0.0;
  }
  double sum = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    const double difference = (a[i] - b[i]) / scale;
    sum += difference * difference;
  }
  return requireFiniteResult(scale * std::sqrt(sum));
}

double cosineDistance(const double* a, const double* b, size_t dimension) {
  double scaleA = 0.0;
  double scaleB = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    requireFiniteElements(a[i], b[i]);
    scaleA = std::max(scaleA, std::abs(a[i]));
    scaleB = std::max(scaleB, std::abs(b[i]));
  }
  if (scaleA == 0.0 || scaleB == 0.0) {
    return 1.0;
  }
  double dot = 0.0;
  double normA = 0.0;
  double normB = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    const double left = a[i] / scaleA;
    const double right = b[i] / scaleB;
    dot += left * right;
    normA += left * left;
    normB += right * right;
  }
  const double similarity = requireFiniteResult(
      dot / (std::sqrt(normA) * std::sqrt(normB)));
  return 1.0 - std::clamp(similarity, -1.0, 1.0);
}

double innerProduct(const double* a, const double* b, size_t dimension) {
  double dot = 0.0;
  double error = 0.0;
  for (size_t i = 0; i < dimension; ++i) {
    requireFiniteElements(a[i], b[i]);
    const double product = a[i] * b[i];
    if (!std::isfinite(product) ||
        (a[i] != 0.0 && b[i] != 0.0 &&
         std::abs(product) < std::numeric_limits<double>::min()) ||
        !addCompensated(product, dot, error) ||
        !addCompensated(std::fma(a[i], b[i], -product), dot, error)) {
      return exactInnerProduct(a, b, dimension);
    }
  }
  const double result = -(dot + error);
  return std::isfinite(result)
      ? result : exactInnerProduct(a, b, dimension);
}

}  // namespace pangrova::vector
