// VectorDistanceTest: Unit tests for SIMD-optimized distance functions.
// Validates: Requirements 2.2 (distance function correctness)
//
// Tests cover all three metrics (L2, cosine, inner product) with:
//   - Mathematical properties (non-negativity, identity, symmetry, range)
//   - Zero vector handling
//   - Various dimensions (1, 3, 4, 7, 8, 15, 16, 128, 768)
//   - Consistency with Java VectorDistanceCalculator semantics

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "vector/VectorDistance.h"
#include "vector/VectorDistanceFunctions.h"
#include "vector/VectorDistanceInput.h"
#include "TestMemoryHelper.h"
#include "velox/buffer/Buffer.h"
#include "velox/core/QueryCtx.h"
#include "velox/expression/EvalCtx.h"
#include "velox/expression/VectorFunction.h"
#include "velox/type/Type.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/tests/utils/VectorMaker.h"

namespace pangrova::vector {
namespace {

constexpr double kEpsilon = 1e-5;

template <typename T>
void verifyContiguousFiniteValidation() {
  const std::vector<T> finite{
      T{0}, -T{0}, std::numeric_limits<T>::denorm_min(),
      -std::numeric_limits<T>::max(), T{1}, T{-2}, T{3}};
  EXPECT_TRUE(detail::finiteContiguous(std::span<const T>(finite).subspan(1)));
  EXPECT_TRUE(detail::finiteContiguous(std::span<const T>{}));
  for (T invalid : {std::numeric_limits<T>::infinity(),
                    -std::numeric_limits<T>::infinity(),
                    std::numeric_limits<T>::quiet_NaN()}) {
    auto values = finite;
    values[4] = invalid;
    EXPECT_FALSE(detail::finiteContiguous(std::span<const T>(values).subspan(1)));
  }
}

TEST(VectorDistanceTest, ContiguousValidationAndWideningPreserveFiniteBitPatterns) {
  verifyContiguousFiniteValidation<float>();
  verifyContiguousFiniteValidation<double>();
  const std::vector<float> source{
      0.0F, -0.0F, std::numeric_limits<float>::denorm_min(),
      std::numeric_limits<float>::max(), -0.3F};
  std::vector<double> widened(source.size());
  detail::widenReal(source, widened.data());
  for (std::size_t i = 0; i < source.size(); ++i) {
    EXPECT_EQ(std::bit_cast<uint64_t>(widened[i]),
              std::bit_cast<uint64_t>(static_cast<double>(source[i])));
  }
}

TEST(VectorDistanceTest, DimensionMismatchFailsClosed) {
  EXPECT_NO_THROW(validateVectorDimensions(768, 768));
  try {
    validateVectorDimensions(768, 1024);
    FAIL() << "dimension mismatch must fail the query";
  } catch (const std::exception& error) {
    EXPECT_NE(
        std::string(error.what()).find("Vector dimension mismatch"),
        std::string::npos);
  }
}

TEST(VectorDistanceTest, DoublePrecisionIsNotRoundedToFloat) {
  const std::vector<double> a = {1.0000000001, 1e-50};
  const std::vector<double> b = {1.0, 0.0};
  EXPECT_DOUBLE_EQ(l2Distance(a.data(), b.data(), a.size()), a[0] - b[0]);
  EXPECT_DOUBLE_EQ(innerProduct(a.data(), b.data(), a.size()), -1.0000000001);

  const std::vector<double> tiny = {1e-50, 0.0};
  EXPECT_NEAR(cosineDistance(tiny.data(), tiny.data(), tiny.size()), 0.0,
              1e-15);
}

TEST(VectorDistanceTest, DoubleNormsPreserveExtremeFiniteMagnitudes) {
  const double zero[] = {0.0, 0.0};
  for (double magnitude : {1e-200, 1e200,
                           std::numeric_limits<double>::denorm_min(),
                           std::numeric_limits<double>::max()}) {
    const double value[] = {magnitude, 0.0};
    const double opposite[] = {-magnitude, 0.0};
    EXPECT_DOUBLE_EQ(l2Distance(value, zero, 2), magnitude);
    EXPECT_DOUBLE_EQ(cosineDistance(value, value, 2), 0.0);
    EXPECT_DOUBLE_EQ(cosineDistance(value, opposite, 2), 2.0);
    EXPECT_DOUBLE_EQ(cosineDistance(value, zero, 2), 1.0);
  }
}

TEST(VectorDistanceTest, DoubleNormsHandleMixedScalesAndCommonLargeCoordinates) {
  const double left[] = {1e200, 1e-200};
  const double right[] = {1e200, 0.0};
  const double orthogonal[] = {0.0, -1e-200};
  EXPECT_DOUBLE_EQ(l2Distance(left, right, 2), 1e-200);
  EXPECT_DOUBLE_EQ(cosineDistance(right, orthogonal, 2), 1.0);
  const double a[] = {3e200, -4e200};
  const double zero[] = {0.0, 0.0};
  EXPECT_NEAR(l2Distance(a, zero, 2) / 5e200, 1.0, 1e-15);
  const double b[] = {3e-200, -4e-200};
  EXPECT_NEAR(cosineDistance(a, b, 2), 0.0, 1e-15);
}

TEST(VectorDistanceTest, DoubleMetricsRejectNonFiniteInputsAndRealOverflow) {
  const double zero[] = {0.0};
  for (double invalid : {std::numeric_limits<double>::infinity(),
                         -std::numeric_limits<double>::infinity(),
                         std::numeric_limits<double>::quiet_NaN()}) {
    EXPECT_THROW(l2Distance(&invalid, zero, 1), std::invalid_argument);
    EXPECT_THROW(cosineDistance(&invalid, zero, 1), std::invalid_argument);
    EXPECT_THROW(innerProduct(&invalid, zero, 1), std::invalid_argument);
  }
  const double maximum[] = {std::numeric_limits<double>::max()};
  const double opposite[] = {-std::numeric_limits<double>::max()};
  const double two[] = {2.0};
  EXPECT_THROW(l2Distance(maximum, opposite, 1), std::overflow_error);
  EXPECT_THROW(innerProduct(maximum, two, 1), std::overflow_error);
}

TEST(VectorDistanceTest, DoubleInnerProductCancelsUnrepresentableProducts) {
  const double left[] = {1e200, 1e200, 1.0};
  const double right[] = {1e200, -1e200, 1.0};
  EXPECT_DOUBLE_EQ(innerProduct(left, right, 3), -1.0);
  const double negative[] = {1e200, -1e200, -1.0};
  EXPECT_DOUBLE_EQ(innerProduct(left, negative, 3), 1.0);
  const double productLeft[] = {1e200, 1e-200};
  const double productRight[] = {1e-200, 1e200};
  EXPECT_DOUBLE_EQ(innerProduct(productLeft, productRight, 2), -2.0);
}

TEST(VectorDistanceTest, DoubleInnerProductHandlesAccumulatorCarryAndBorrow) {
  const double large = std::ldexp(1.0, 600);
  const double factor = std::ldexp(1.0, 451);
  const double carryLeft[] = {large, large, large, large, 1.0};
  const double carryRight[] = {factor, factor, -factor, -factor, 1.0};
  EXPECT_DOUBLE_EQ(innerProduct(carryLeft, carryRight, 5), -1.0);
  const double borrowLeft[] = {large, large};
  const double borrowRight[] = {factor, -(factor - std::ldexp(1.0, 399))};
  EXPECT_DOUBLE_EQ(innerProduct(borrowLeft, borrowRight, 2), -std::ldexp(1.0, 999));
}

TEST(VectorDistanceTest, DoubleInnerProductRoundsSubnormalSumsTiesToEven) {
  const double tiny = std::numeric_limits<double>::denorm_min();
  const double half[] = {0.5};
  EXPECT_DOUBLE_EQ(innerProduct(&tiny, half, 1), 0.0);
  const double oneAndHalf[] = {1.5};
  EXPECT_DOUBLE_EQ(innerProduct(&tiny, oneAndHalf, 1), -2.0 * tiny);
  const double left[] = {tiny, tiny, tiny};
  const double right[] = {0.5, 0.5, 0.5};
  EXPECT_DOUBLE_EQ(innerProduct(left, right, 3), -2.0 * tiny);
  const double negative[] = {-tiny, -tiny, -tiny};
  EXPECT_DOUBLE_EQ(innerProduct(negative, right, 3), 2.0 * tiny);
}

TEST(VectorDistanceTest, DoubleInnerProductRoundsNormalSumsTiesToEven) {
  const double right[] = {1e200, -1e200, 1.0, 1.0};
  const double even[] = {1e200, 1e200, 1.0, std::ldexp(1.0, -53)};
  EXPECT_DOUBLE_EQ(innerProduct(even, right, 4), -1.0);
  const double next = std::nextafter(1.0, 2.0);
  const double odd[] = {1e200, 1e200, next, std::ldexp(1.0, -53)};
  EXPECT_DOUBLE_EQ(innerProduct(odd, right, 4), -std::nextafter(next, 2.0));
}

TEST(VectorDistanceTest, DoubleInnerProductPreservesFiniteLimitAndDetectsOverflow) {
  const double maximum = std::numeric_limits<double>::max();
  const double finite[] = {1e200, 1e200, maximum, std::ldexp(1.0, 969)};
  const double right[] = {1e200, -1e200, 1.0, 1.0};
  EXPECT_DOUBLE_EQ(innerProduct(finite, right, 4), -maximum);
  const double overflow[] = {1e200, 1e200, maximum, std::ldexp(1.0, 970)};
  EXPECT_THROW(innerProduct(overflow, right, 4), std::overflow_error);
}

TEST(VectorDistanceTest, DoubleInnerProductCompensatesOrdinaryCancellation) {
  const double left[] = {1e100, 1.0, 1e100};
  const double right[] = {1.0, 1.0, -1.0};
  EXPECT_DOUBLE_EQ(innerProduct(left, right, 3), -1.0);
  const double zero[] = {0.0, -0.0};
  EXPECT_DOUBLE_EQ(innerProduct(zero, zero, 2), 0.0);
  EXPECT_TRUE(std::signbit(innerProduct(
      static_cast<const double*>(nullptr), static_cast<const double*>(nullptr), 0)));
}

class VectorDistanceFunctionBoundaryTest : public ::testing::Test {
 protected:
  void SetUp() override {
    pool_ = pangrova::test::testLeafPool("vector-distance-function-boundary");
    maker_ = std::make_unique<facebook::velox::test::VectorMaker>(pool_.get());
    registerVectorDistanceFunctions();
  }

  template <typename T>
  facebook::velox::VectorPtr array(const std::vector<T>& value) {
    return maker_->arrayVector<T>(std::vector<std::vector<T>>{value});
  }

  facebook::velox::VectorPtr evaluateBatch(
      const std::string& name,
      facebook::velox::VectorPtr left,
      facebook::velox::VectorPtr right,
      const facebook::velox::SelectivityVector& rows) {
    facebook::velox::core::QueryConfig config{{}};
    auto function = facebook::velox::exec::getVectorFunction(
        name, {left->type(), right->type()}, {}, config);
    if (!function) {
      throw std::runtime_error("Distance SQL function was not registered");
    }
    facebook::velox::core::ExecCtx execution(pool_.get(), nullptr);
    facebook::velox::exec::EvalCtx context(&execution);
    std::vector<facebook::velox::VectorPtr> args{std::move(left), std::move(right)};
    facebook::velox::VectorPtr result;
    function->apply(rows, args, facebook::velox::DOUBLE(), context, result);
    return result;
  }

  double evaluate(
      const std::string& name,
      facebook::velox::VectorPtr left,
      facebook::velox::VectorPtr right) {
    auto result = evaluateBatch(name, std::move(left), std::move(right),
        facebook::velox::SelectivityVector(1));
    return result->asFlatVector<double>()->valueAt(0);
  }

  facebook::velox::VectorPtr dictionary(
      const facebook::velox::VectorPtr& values,
      const std::vector<facebook::velox::vector_size_t>& mapping) {
    auto indices = facebook::velox::AlignedBuffer::allocate<facebook::velox::vector_size_t>(
        mapping.size(), pool_.get());
    std::copy(mapping.begin(), mapping.end(),
        indices->asMutable<facebook::velox::vector_size_t>());
    return facebook::velox::BaseVector::wrapInDictionary(
        nullptr, indices, static_cast<facebook::velox::vector_size_t>(mapping.size()), values);
  }

  std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  std::unique_ptr<facebook::velox::test::VectorMaker> maker_;
};

TEST_F(VectorDistanceFunctionBoundaryTest, DoubleAndMixedArraysRetainExtremeMagnitudes) {
  for (double magnitude : {1e-200, 1e200}) {
    auto value = array<double>({magnitude, 0.0});
    EXPECT_DOUBLE_EQ(evaluate("cosine_distance", value, value), 0.0);
    EXPECT_DOUBLE_EQ(evaluate("pangrova_cosine_similarity", value, value), 1.0);
    auto direction = array<float>({1.0F, 0.0F});
    EXPECT_DOUBLE_EQ(evaluate("cosine_distance", value, direction), 0.0);
    EXPECT_DOUBLE_EQ(evaluate("cosine_distance", direction, value), 0.0);
    EXPECT_DOUBLE_EQ(evaluate("l2_distance", value, array<float>({0.0F, 0.0F})), magnitude);
    EXPECT_DOUBLE_EQ(evaluate("inner_product", value, direction), -magnitude);
  }
}

TEST_F(VectorDistanceFunctionBoundaryTest, DoubleInnerProductRetainsCancellationResidual) {
  EXPECT_DOUBLE_EQ(evaluate("inner_product",
      array<double>({1e200, 1e200, 1.0}),
      array<double>({1e200, -1e200, 1.0})), -1.0);
  EXPECT_DOUBLE_EQ(evaluate("inner_product",
      array<double>({1e100, 1.0, 1e100}),
      array<float>({1.0F, 1.0F, -1.0F})), -1.0);
}

TEST_F(VectorDistanceFunctionBoundaryTest, RejectsNonFiniteInputsAndResults) {
  for (const auto* name : {"l2_distance", "cosine_distance", "inner_product",
                           "pangrova_cosine_similarity"}) {
    for (double invalid : {std::numeric_limits<double>::infinity(),
                           std::numeric_limits<double>::quiet_NaN()}) {
      EXPECT_THROW(evaluate(name, array<double>({invalid}), array<float>({0.0F})),
                   std::exception);
    }
  }
  EXPECT_THROW(evaluate("inner_product",
      array<double>({std::numeric_limits<double>::max()}), array<float>({2.0F})),
      std::exception);
}

TEST_F(VectorDistanceFunctionBoundaryTest, FlatAndRepeatedOuterEncodingsMatchUnmodifiedKernels) {
  namespace sdk = facebook::velox;
  const std::vector<std::vector<float>> base{{1.0F, -2.0F}, {3.0F, 4.0F}, {0.0F, 0.0F}};
  std::vector<sdk::vector_size_t> mapping;
  for (int i = 0; i < 64; ++i) mapping.push_back((i * 2) % 3);
  auto left = dictionary(maker_->arrayVector<float>(base), mapping);
  const std::vector<float> needle{1.0F, 3.0F};
  const auto rowCount = static_cast<sdk::vector_size_t>(mapping.size());
  auto right = sdk::BaseVector::wrapInConstant(rowCount, 0, array<float>(needle));
  auto direct = maker_->arrayVector<float>(base);
  const sdk::SelectivityVector rows(rowCount);
  for (const auto* name : {"l2_distance", "cosine_distance", "inner_product",
                           "pangrova_cosine_similarity"}) {
    auto owned = evaluateBatch(name, left, right, rows);
    const auto* result = owned->asFlatVector<double>();
    const auto expectedRight = array<float>(needle);
    for (sdk::vector_size_t row = 0; row < rowCount; ++row) {
      const auto& value = base[mapping[row]];
      const auto expected = std::string(name) == "l2_distance" ? l2Distance(value.data(), needle.data(), value.size())
          : std::string(name) == "inner_product" ? innerProduct(value.data(), needle.data(), value.size())
          : std::string(name) == "cosine_distance" ? cosineDistance(value.data(), needle.data(), value.size())
          : 1.0 - cosineDistance(value.data(), needle.data(), value.size());
      EXPECT_DOUBLE_EQ(result->valueAt(row), expected);
    }
    // Exercise the identity mapping and a repeated REAL->DOUBLE conversion too.
    auto original = evaluateBatch(name, direct, sdk::BaseVector::wrapInConstant(3, 0, expectedRight),
        sdk::SelectivityVector(3));
    auto widened = evaluateBatch(name, left, sdk::BaseVector::wrapInConstant(rowCount, 0,
        array<double>({1.0, 3.0})), rows);
    for (sdk::vector_size_t row = 0; row < rowCount; ++row) {
      const std::vector<double> a(base[mapping[row]].begin(), base[mapping[row]].end());
      const std::vector<double> b{1.0, 3.0};
      const auto expected = std::string(name) == "l2_distance" ? l2Distance(a.data(), b.data(), a.size())
          : std::string(name) == "inner_product" ? innerProduct(a.data(), b.data(), a.size())
          : std::string(name) == "cosine_distance" ? cosineDistance(a.data(), b.data(), a.size())
          : 1.0 - cosineDistance(a.data(), b.data(), a.size());
      EXPECT_DOUBLE_EQ(original->asFlatVector<double>()->valueAt(mapping[row]), result->valueAt(row));
      EXPECT_DOUBLE_EQ(widened->asFlatVector<double>()->valueAt(row), expected);
    }
  }
}

TEST_F(VectorDistanceFunctionBoundaryTest, DoubleDictionaryRetainsExactStoredPrecision) {
  namespace sdk = facebook::velox;
  const std::vector<std::vector<double>> values{
      {1.0000000001, 1e-200}, {1e200, -1e-200}, {-2.0, 3.0}};
  const std::vector<double> needle{1.0, 0.0};
  std::vector<sdk::vector_size_t> indices;
  for (int i = 0; i < 65; ++i) indices.push_back((i * 2) % 3);
  const auto count = static_cast<sdk::vector_size_t>(indices.size());
  auto left = dictionary(maker_->arrayVector<double>(values), indices);
  auto right = sdk::BaseVector::wrapInConstant(count, 0, array<double>(needle));
  auto result = evaluateBatch("l2_distance", left, right, sdk::SelectivityVector(count));
  for (sdk::vector_size_t row = 0; row < count; ++row) {
    const auto& value = values[indices[row]];
    EXPECT_DOUBLE_EQ(result->asFlatVector<double>()->valueAt(row),
        l2Distance(value.data(), needle.data(), value.size()));
  }
}

TEST_F(VectorDistanceFunctionBoundaryTest, EncodedChildrenAndVaryingMixedDimensionsUseOnlyTheirLogicalSlices) {
  namespace sdk = facebook::velox;
  auto encodedChild = dictionary(maker_->flatVector<float>({1.0F, 2.0F, 3.0F, 4.0F}), {3, 0, 2, 1, 0, 3});
  auto left = maker_->arrayVector({0, 1, 5, 6}, encodedChild);
  auto right = maker_->arrayVector<double>({{2.0}, {5.0, 6.0, 7.0, 8.0}, {9.0}, {}});
  auto output = evaluateBatch("inner_product", left, right, sdk::SelectivityVector(4));
  EXPECT_DOUBLE_EQ(output->asFlatVector<double>()->valueAt(0), -8.0);
  EXPECT_DOUBLE_EQ(output->asFlatVector<double>()->valueAt(1), -(5.0 + 18.0 + 14.0 + 8.0));
  EXPECT_DOUBLE_EQ(output->asFlatVector<double>()->valueAt(2), -36.0);
  EXPECT_DOUBLE_EQ(output->asFlatVector<double>()->valueAt(3), -0.0);

  auto constantChild = sdk::BaseVector::wrapInConstant(6, 0, maker_->flatVector<double>({2.0}));
  auto repeated = maker_->arrayVector({0, 1, 5, 6}, constantChild);
  auto widened = evaluateBatch("inner_product", repeated, left, sdk::SelectivityVector(4));
  EXPECT_DOUBLE_EQ(widened->asFlatVector<double>()->valueAt(0), -8.0);
  EXPECT_DOUBLE_EQ(widened->asFlatVector<double>()->valueAt(1), -14.0);
  EXPECT_DOUBLE_EQ(widened->asFlatVector<double>()->valueAt(2), -8.0);
}

TEST_F(VectorDistanceFunctionBoundaryTest, NullsAndSparseSelectionNeverInspectUnselectedElements) {
  namespace sdk = facebook::velox;
  using Nullable = std::optional<std::vector<std::optional<float>>>;
  std::vector<Nullable> values{
      std::vector<std::optional<float>>{1.0F},
      std::vector<std::optional<float>>{std::nullopt},
      std::nullopt,
      std::vector<std::optional<float>>{3.0F}};
  auto source = maker_->arrayVectorNullable<float>(values);
  auto right = maker_->arrayVector<float>({{2.0F}, {2.0F}, {2.0F}, {2.0F}});
  sdk::SelectivityVector selected(4, true);
  selected.setValid(1, false);
  selected.updateBounds();
  auto answer = evaluateBatch("inner_product", source, right, selected);
  EXPECT_DOUBLE_EQ(answer->asFlatVector<double>()->valueAt(0), -2.0);
  EXPECT_TRUE(answer->isNullAt(2));
  EXPECT_DOUBLE_EQ(answer->asFlatVector<double>()->valueAt(3), -6.0);
  EXPECT_THROW(evaluateBatch("l2_distance", source, right, sdk::SelectivityVector(4)), std::exception);

  auto allNull = sdk::BaseVector::wrapInConstant(4, 2, source);
  auto nullOutput = evaluateBatch("cosine_distance", allNull, right, sdk::SelectivityVector(4));
  for (sdk::vector_size_t row = 0; row < 4; ++row) EXPECT_TRUE(nullOutput->isNullAt(row));
  // A valid Velox flat child can have no values allocation when every
  // physical element is null. Reject without computing a pointer offset.
  auto nullElements = std::make_shared<sdk::FlatVector<float>>(
      pool_.get(), sdk::REAL(), sdk::allocateNulls(2, pool_.get(), sdk::bits::kNull),
      2, nullptr, std::vector<sdk::BufferPtr>{});
  auto innerNulls = maker_->arrayVector({0}, nullElements);
  EXPECT_THROW(evaluate("inner_product", innerNulls, array<float>({1.0F, 2.0F})),
      std::exception);
  EXPECT_THROW(evaluate("inner_product", innerNulls, array<double>({1.0, 2.0})),
      std::exception);
  auto finiteAndNaN = maker_->arrayVector<float>(
      {{1.0F}, {std::numeric_limits<float>::quiet_NaN()}, {3.0F}});
  sdk::SelectivityVector finiteRows(3, true);
  finiteRows.setValid(1, false);
  finiteRows.updateBounds();
  auto finiteOutput = evaluateBatch("l2_distance", finiteAndNaN,
      maker_->arrayVector<float>({{1.0F}, {2.0F}, {3.0F}}), finiteRows);
  EXPECT_DOUBLE_EQ(finiteOutput->asFlatVector<double>()->valueAt(0), 0.0);
  EXPECT_DOUBLE_EQ(finiteOutput->asFlatVector<double>()->valueAt(2), 0.0);
  auto nonFinite = maker_->arrayVector<double>({{std::numeric_limits<double>::quiet_NaN()}});
  EXPECT_THROW(evaluateBatch("cosine_distance", sdk::BaseVector::wrapInConstant(1, 2, source),
      nonFinite, sdk::SelectivityVector(1)), std::exception);
  EXPECT_THROW(evaluate("inner_product", array<float>({1.0F}), array<double>({1.0, 2.0})),
      std::exception);
}

TEST(VectorDistanceTest, RegisteredDistanceFunctionsAcceptAllVectorPrecisions) {
  registerVectorDistanceFunctions();
  const auto realArray = facebook::velox::ARRAY(facebook::velox::REAL());
  const auto doubleArray = facebook::velox::ARRAY(facebook::velox::DOUBLE());
  for (const auto* name : {"l2_distance", "cosine_distance", "inner_product",
                           "pangrova_cosine_similarity"}) {
    for (const auto& left : {realArray, doubleArray}) {
      for (const auto& right : {realArray, doubleArray}) {
        const auto result = facebook::velox::exec::resolveVectorFunction(
            name, {left, right});
        ASSERT_NE(result, nullptr) << name << " left=" << left->toString()
                                   << " right=" << right->toString();
        EXPECT_EQ(result->kind(), facebook::velox::TypeKind::DOUBLE);
      }
    }
  }
}

// --- L2 Distance Tests ---

TEST(VectorDistanceTest, L2DistanceIdenticalVectors) {
  std::vector<float> a = {1.0f, 2.0f, 3.0f, 4.0f};
  EXPECT_DOUBLE_EQ(l2Distance(a.data(), a.data(), a.size()), 0.0);
}

TEST(VectorDistanceTest, L2DistanceNonNegative) {
  std::vector<float> a = {1.0f, -2.0f, 3.0f};
  std::vector<float> b = {-4.0f, 5.0f, -6.0f};
  EXPECT_GE(l2Distance(a.data(), b.data(), a.size()), 0.0);
}

TEST(VectorDistanceTest, L2DistanceSymmetry) {
  std::vector<float> a = {1.0f, 2.0f, 3.0f, 4.0f, 5.0f};
  std::vector<float> b = {5.0f, 4.0f, 3.0f, 2.0f, 1.0f};
  double ab = l2Distance(a.data(), b.data(), a.size());
  double ba = l2Distance(b.data(), a.data(), a.size());
  EXPECT_DOUBLE_EQ(ab, ba);
}

TEST(VectorDistanceTest, L2DistanceKnownValue) {
  // sqrt((3-1)^2 + (4-2)^2) = sqrt(4+4) = sqrt(8) = 2*sqrt(2)
  std::vector<float> a = {1.0f, 2.0f};
  std::vector<float> b = {3.0f, 4.0f};
  double expected = std::sqrt(8.0);
  EXPECT_NEAR(l2Distance(a.data(), b.data(), a.size()), expected, kEpsilon);
}

TEST(VectorDistanceTest, L2DistanceSingleDimension) {
  std::vector<float> a = {3.0f};
  std::vector<float> b = {7.0f};
  EXPECT_NEAR(l2Distance(a.data(), b.data(), 1), 4.0, kEpsilon);
}

// Test with dimension 8 (AVX2 boundary) and 16 (AVX-512 boundary).
TEST(VectorDistanceTest, L2DistanceDimension8) {
  std::vector<float> a(8, 1.0f);
  std::vector<float> b(8, 2.0f);
  // sqrt(8 * 1.0) = sqrt(8)
  EXPECT_NEAR(l2Distance(a.data(), b.data(), 8), std::sqrt(8.0), kEpsilon);
}

TEST(VectorDistanceTest, L2DistanceDimension16) {
  std::vector<float> a(16, 1.0f);
  std::vector<float> b(16, 2.0f);
  // sqrt(16 * 1.0) = 4.0
  EXPECT_NEAR(l2Distance(a.data(), b.data(), 16), 4.0, kEpsilon);
}

TEST(VectorDistanceTest, L2DistanceNonAlignedDimension) {
  // Dimension 7 — tests scalar tail handling for SIMD paths.
  std::vector<float> a = {1.0f, 2.0f, 3.0f, 4.0f, 5.0f, 6.0f, 7.0f};
  std::vector<float> b = {7.0f, 6.0f, 5.0f, 4.0f, 3.0f, 2.0f, 1.0f};
  // sum of (6^2 + 4^2 + 2^2 + 0 + 2^2 + 4^2 + 6^2) = 36+16+4+0+4+16+36 = 112
  EXPECT_NEAR(
      l2Distance(a.data(), b.data(), a.size()), std::sqrt(112.0), kEpsilon);
}

TEST(VectorDistanceTest, L2DistanceLargeDimension) {
  // 768-dim (typical embedding size) — exercises full SIMD loop.
  constexpr size_t kDim = 768;
  std::vector<float> a(kDim, 0.1f);
  std::vector<float> b(kDim, 0.2f);
  // sqrt(768 * 0.01) = sqrt(7.68)
  EXPECT_NEAR(
      l2Distance(a.data(), b.data(), kDim), std::sqrt(7.68), kEpsilon);
}

// --- Cosine Distance Tests ---

TEST(VectorDistanceTest, CosineDistanceIdenticalVectors) {
  std::vector<float> a = {1.0f, 2.0f, 3.0f};
  EXPECT_NEAR(cosineDistance(a.data(), a.data(), a.size()), 0.0, kEpsilon);
}

TEST(VectorDistanceTest, CosineDistanceOppositeVectors) {
  std::vector<float> a = {1.0f, 0.0f};
  std::vector<float> b = {-1.0f, 0.0f};
  EXPECT_NEAR(cosineDistance(a.data(), b.data(), a.size()), 2.0, kEpsilon);
}

TEST(VectorDistanceTest, CosineDistanceOrthogonalVectors) {
  std::vector<float> a = {1.0f, 0.0f};
  std::vector<float> b = {0.0f, 1.0f};
  EXPECT_NEAR(cosineDistance(a.data(), b.data(), a.size()), 1.0, kEpsilon);
}

TEST(VectorDistanceTest, CosineDistanceZeroVectorReturnsOne) {
  std::vector<float> a = {1.0f, 2.0f, 3.0f};
  std::vector<float> zero = {0.0f, 0.0f, 0.0f};
  EXPECT_DOUBLE_EQ(cosineDistance(a.data(), zero.data(), a.size()), 1.0);
  EXPECT_DOUBLE_EQ(cosineDistance(zero.data(), a.data(), a.size()), 1.0);
  EXPECT_DOUBLE_EQ(cosineDistance(zero.data(), zero.data(), a.size()), 1.0);
}

TEST(VectorDistanceTest, CosineDistanceRangeZeroToTwo) {
  // Parallel vectors → 0, orthogonal → 1, anti-parallel → 2.
  std::vector<float> a = {3.0f, 4.0f};
  std::vector<float> b = {6.0f, 8.0f};  // same direction, different magnitude
  EXPECT_NEAR(cosineDistance(a.data(), b.data(), a.size()), 0.0, kEpsilon);
}

TEST(VectorDistanceTest, CosineDistanceSymmetry) {
  std::vector<float> a = {1.0f, 2.0f, 3.0f, 4.0f};
  std::vector<float> b = {4.0f, 3.0f, 2.0f, 1.0f};
  double ab = cosineDistance(a.data(), b.data(), a.size());
  double ba = cosineDistance(b.data(), a.data(), a.size());
  EXPECT_DOUBLE_EQ(ab, ba);
}

TEST(VectorDistanceTest, CosineDistanceDimension8) {
  std::vector<float> a(8, 1.0f);
  std::vector<float> b(8, 1.0f);
  EXPECT_NEAR(cosineDistance(a.data(), b.data(), 8), 0.0, kEpsilon);
}

TEST(VectorDistanceTest, CosineDistanceLargeDimension) {
  constexpr size_t kDim = 128;
  std::vector<float> a(kDim);
  std::vector<float> b(kDim);
  for (size_t i = 0; i < kDim; ++i) {
    a[i] = static_cast<float>(i) * 0.01f;
    b[i] = static_cast<float>(kDim - i) * 0.01f;
  }
  double d = cosineDistance(a.data(), b.data(), kDim);
  EXPECT_GE(d, 0.0);
  EXPECT_LE(d, 2.0);
}

// --- Inner Product Tests ---

TEST(VectorDistanceTest, InnerProductKnownValue) {
  // dot(a, b) = 1*4 + 2*5 + 3*6 = 32, innerProduct = -32
  std::vector<float> a = {1.0f, 2.0f, 3.0f};
  std::vector<float> b = {4.0f, 5.0f, 6.0f};
  EXPECT_NEAR(innerProduct(a.data(), b.data(), a.size()), -32.0, kEpsilon);
}

TEST(VectorDistanceTest, InnerProductZeroVectors) {
  std::vector<float> a = {1.0f, 2.0f};
  std::vector<float> zero = {0.0f, 0.0f};
  EXPECT_DOUBLE_EQ(innerProduct(a.data(), zero.data(), a.size()), 0.0);
}

TEST(VectorDistanceTest, InnerProductSymmetry) {
  std::vector<float> a = {1.0f, -2.0f, 3.0f, -4.0f};
  std::vector<float> b = {5.0f, 6.0f, -7.0f, 8.0f};
  double ab = innerProduct(a.data(), b.data(), a.size());
  double ba = innerProduct(b.data(), a.data(), a.size());
  EXPECT_DOUBLE_EQ(ab, ba);
}

TEST(VectorDistanceTest, InnerProductDimension8) {
  std::vector<float> a(8, 2.0f);
  std::vector<float> b(8, 3.0f);
  // dot = 8 * 6 = 48, innerProduct = -48
  EXPECT_NEAR(innerProduct(a.data(), b.data(), 8), -48.0, kEpsilon);
}

TEST(VectorDistanceTest, InnerProductDimension15) {
  // Non-aligned dimension to test scalar tail.
  std::vector<float> a(15, 1.0f);
  std::vector<float> b(15, 1.0f);
  // dot = 15, innerProduct = -15
  EXPECT_NEAR(innerProduct(a.data(), b.data(), 15), -15.0, kEpsilon);
}

TEST(VectorDistanceTest, InnerProductLargeDimension) {
  constexpr size_t kDim = 768;
  std::vector<float> a(kDim, 0.5f);
  std::vector<float> b(kDim, 0.5f);
  // dot = 768 * 0.25 = 192, innerProduct = -192
  EXPECT_NEAR(innerProduct(a.data(), b.data(), kDim), -192.0, kEpsilon);
}

}  // namespace
}  // namespace pangrova::vector
