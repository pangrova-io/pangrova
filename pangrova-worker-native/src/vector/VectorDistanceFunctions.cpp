// VectorDistanceFunctions: Velox VectorFunction implementations for
// l2_distance, cosine_distance, inner_product, and the Pangrova SQL
// cosine_similarity alias. REAL/REAL uses the float32 SIMD kernel; any DOUBLE
// input is evaluated in double precision without rounding stored values.
#include "vector/VectorDistanceFunctions.h"

#include <cmath>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "vector/VectorDistance.h"
#include "vector/VectorDistanceInput.h"
#include "velox/buffer/Buffer.h"
#include "velox/common/base/Exceptions.h"
#include "velox/expression/DecodedArgs.h"
#include "velox/expression/VectorFunction.h"
#include "velox/type/Type.h"
#include "velox/vector/BaseVector.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace pangrova::vector {

namespace {

using namespace facebook::velox;

// The decoded outer array owns the physical offsets. Same-precision flat
// children can be borrowed for the lifetime of this apply(), including
// constant/dictionary outer arrays. Encoded or widened children use one
// pool-accounted row buffer, never a copy of the full selected batch.
template <typename T>
class ArrayInput {
 public:
  ArrayInput(const DecodedVector& decoded, const SelectivityVector& rows,
             memory::MemoryPool* pool)
      : decoded_(decoded), rows_(rows), pool_(pool) {}

  std::span<const T> view(vector_size_t row) {
    if (!base_) initialize();
    const auto index = decoded_.index(row);
    if (lastIndex_ && *lastIndex_ == index) return lastView_;

    VELOX_USER_CHECK(index >= 0 && index < base_->size(),
                     "Vector distance array index is invalid");
    const auto offset = base_->offsetAt(index);
    const auto size = base_->sizeAt(index);
    VELOX_USER_CHECK(offset >= 0 && size >= 0 && offset <= elements_->size() &&
                         size <= elements_->size() - offset,
                     "Vector distance array element range is invalid");
    const auto count = static_cast<size_t>(size);
    if (size == 0) {
      lastView_ = {};
    } else if (flat_) {
      // Velox permits absent values storage only when all elements are null.
      VELOX_USER_CHECK(flatValues_ != nullptr,
                       "Vector distance does not accept null elements");
      auto values = std::span<const T>(flatValues_ + offset, count);
      if (!validated(index)) {
        validateFlat(*flat_, offset, size, values);
        markValidated(index);
      }
      lastView_ = values;
    } else if (widenedReal_) {
      VELOX_USER_CHECK(realValues_ != nullptr,
                       "Vector distance does not accept null elements");
      auto values = std::span<const float>(realValues_ + offset, count);
      if (!validated(index)) {
        validateFlat(*widenedReal_, offset, size, values);
        markValidated(index);
      }
      lastView_ = widen(values);
    } else {
      lastView_ = gather(offset, size);
    }
    lastIndex_ = index;
    return lastView_;
  }

 private:
  void initialize() {
    // Initialization is lazy: a null constant may have no ArrayVector base.
    // Its shape is never read, but any selected non-null counterpart is
    // still validated just as in the previous eager batch extraction.
    const auto* decodedBase = decoded_.base();
    VELOX_USER_CHECK(decodedBase != nullptr, "Vector distance requires an array");
    base_ = decodedBase->as<ArrayVector>();
    VELOX_USER_CHECK(base_, "Vector distance requires an array");
    elements_ = base_->elements().get();
    elementKind_ = elements_->typeKind();
    VELOX_USER_CHECK(
        elementKind_ == TypeKind::REAL || elementKind_ == TypeKind::DOUBLE,
        "Vector distance requires REAL or DOUBLE array elements");
    constexpr TypeKind target = std::is_same_v<T, float>
        ? TypeKind::REAL
        : TypeKind::DOUBLE;
    if (elementKind_ == target) {
      flat_ = elements_->asFlatVector<T>();
    }
    if constexpr (std::is_same_v<T, double>) {
      if (elementKind_ == TypeKind::REAL) {
        widenedReal_ = elements_->asFlatVector<float>();
      }
    }
    if (flat_) {
      flatValues_ = flat_->template rawValues<T>();
      flatMayHaveNulls_ = flat_->mayHaveNulls();
    } else if (widenedReal_) {
      realValues_ = widenedReal_->rawValues<float>();
      flatMayHaveNulls_ = widenedReal_->mayHaveNulls();
    } else {
      decodedElements_.emplace(*elements_);
      return;
    }
    // Dictionary indices may refer to a base much larger than this batch.
    // Cache successful validations only when the pool-accounted bitmap is
    // bounded by the selected row count. Constants need only lastIndex_.
    if (!decoded_.isIdentityMapping() && !decoded_.isConstantMapping()) {
      const auto count = static_cast<size_t>(base_->size());
      const auto words = (count + 63) / 64;
      if (words <= static_cast<size_t>(rows_.countSelected()) / sizeof(uint64_t)) {
        validatedRows_ = AlignedBuffer::allocate<uint64_t>(words, pool_, uint64_t{0});
      }
    }
  }

  template <typename Element>
  void validateFlat(const FlatVector<Element>& flat,
                    vector_size_t offset, vector_size_t size,
                    std::span<const Element> values) const {
    if (!flatMayHaveNulls_) {
      VELOX_USER_CHECK(detail::finiteContiguous(values),
                       "Vector distance requires finite elements");
      return;
    }
    for (vector_size_t i = 0; i < size; ++i) {
      VELOX_USER_CHECK(!flat.isNullAt(offset + i),
                       "Vector distance does not accept null elements");
      VELOX_USER_CHECK(std::isfinite(values[i]),
                       "Vector distance requires finite elements");
    }
  }

  bool validated(vector_size_t index) const {
    return validatedRows_ &&
        (validatedRows_->as<uint64_t>()[index / 64] &
         (uint64_t{1} << (index % 64))) != 0;
  }

  void markValidated(vector_size_t index) {
    if (validatedRows_) {
      validatedRows_->asMutable<uint64_t>()[index / 64] |=
          uint64_t{1} << (index % 64);
    }
  }

  T* scratch(size_t count) {
    if (count > scratchCapacity_) {
      scratch_ = AlignedBuffer::allocate<T>(count, pool_);
      scratchCapacity_ = count;
    }
    return scratch_->asMutable<T>();
  }

  std::span<const T> widen(std::span<const float> source) {
    auto* destination = scratch(source.size());
    if constexpr (std::is_same_v<T, double>) {
      detail::widenReal(source, destination);
    } else {
      // Only a DOUBLE target selects widenedReal_.
      VELOX_FAIL("Invalid vector distance widening target");
    }
    return {destination, source.size()};
  }

  std::span<const T> gather(vector_size_t offset, vector_size_t size) {
    const auto count = static_cast<size_t>(size);
    auto* values = scratch(count);
    for (vector_size_t i = 0; i < size; ++i) {
      auto elementIndex = offset + i;
      VELOX_USER_CHECK(!decodedElements_->isNullAt(elementIndex),
                       "Vector distance does not accept null elements");
      const double source = elementKind_ == TypeKind::REAL
          ? decodedElements_->valueAt<float>(elementIndex)
          : decodedElements_->valueAt<double>(elementIndex);
      VELOX_USER_CHECK(std::isfinite(source),
                       "Vector distance requires finite elements");
      values[i] = static_cast<T>(source);
    }
    return {values, count};
  }

  const DecodedVector& decoded_;
  const SelectivityVector& rows_;
  memory::MemoryPool* pool_;
  const ArrayVector* base_{nullptr};
  const BaseVector* elements_{nullptr};
  TypeKind elementKind_{TypeKind::UNKNOWN};
  const FlatVector<T>* flat_{nullptr};
  const T* flatValues_{nullptr};
  const FlatVector<float>* widenedReal_{nullptr};
  const float* realValues_{nullptr};
  bool flatMayHaveNulls_{false};
  std::optional<DecodedVector> decodedElements_;
  BufferPtr validatedRows_;
  BufferPtr scratch_;
  size_t scratchCapacity_{0};
  std::optional<vector_size_t> lastIndex_;
  std::span<const T> lastView_;
};

using FloatDistanceFn = double (*)(const float*, const float*, size_t);
using DoubleDistanceFn = double (*)(const double*, const double*, size_t);

template <typename T>
void evaluateRows(
    const SelectivityVector& rows,
    const DecodedVector& left,
    const DecodedVector& right,
    FlatVector<double>* result,
    double (*distance)(const T*, const T*, size_t),
    bool similarity,
    memory::MemoryPool* pool) {
  ArrayInput<T> leftArrays(left, rows, pool);
  ArrayInput<T> rightArrays(right, rows, pool);
  const bool leftMayHaveNulls = left.mayHaveNulls();
  const bool rightMayHaveNulls = right.mayHaveNulls();
  rows.applyToSelected([&](vector_size_t row) {
    const bool leftNull = leftMayHaveNulls && left.isNullAt(row);
    const bool rightNull = rightMayHaveNulls && right.isNullAt(row);
    const auto a = leftNull ? std::span<const T>{} : leftArrays.view(row);
    const auto b = rightNull ? std::span<const T>{} : rightArrays.view(row);
    if (leftNull || rightNull) {
      result->setNull(row, true);
      return;
    }
    validateVectorDimensions(a.size(), b.size());
    const double value = distance(a.data(), b.data(), a.size());
    VELOX_USER_CHECK(std::isfinite(value),
                     "Vector distance result exceeds DOUBLE range");
    result->set(row, similarity ? 1.0 - value : value);
  });
}

// Generic Velox VectorFunction for vector distance computation.
// Borrows flat arrays directly; materializes only one encoded or widened row per operand.
class VectorDistanceFunction : public exec::VectorFunction {
 public:
  VectorDistanceFunction(
      FloatDistanceFn floatFn,
      DoubleDistanceFn doubleFn,
      bool similarity = false)
      : floatFn_(floatFn), doubleFn_(doubleFn), similarity_(similarity) {}

  void apply(
      const SelectivityVector& rows,
      std::vector<VectorPtr>& args,
      const TypePtr& /* outputType */,
      exec::EvalCtx& context,
      VectorPtr& result) const override {
    auto localResult = BaseVector::create(DOUBLE(), rows.end(), context.pool());
    auto flatResult = localResult->asFlatVector<double>();

    // Decode both ARRAY arguments.
    exec::DecodedArgs decodedArgs(rows, args, context);
    auto& decodedLeft = *decodedArgs.at(0);
    auto& decodedRight = *decodedArgs.at(1);

    const auto leftKind = args[0]->type()->childAt(0)->kind();
    const auto rightKind = args[1]->type()->childAt(0)->kind();
    if (leftKind == TypeKind::REAL && rightKind == TypeKind::REAL) {
      evaluateRows<float>(rows, decodedLeft, decodedRight, flatResult,
                          floatFn_, similarity_, context.pool());
    } else {
      evaluateRows<double>(rows, decodedLeft, decodedRight, flatResult,
                           doubleFn_, similarity_, context.pool());
    }

    context.moveOrCopyResult(localResult, rows, result);
  }

 private:
  FloatDistanceFn floatFn_;
  DoubleDistanceFn doubleFn_;
  bool similarity_;
};

}  // namespace

void validateVectorDimensions(
    std::size_t left_size,
    std::size_t right_size) {
  VELOX_USER_CHECK_EQ(
      left_size,
      right_size,
      "Vector dimension mismatch: left={}, right={}",
      left_size,
      right_size);
}

// Builds both declared VECTOR element precisions and mixed SQL literals.
// Each registerVectorFunction call takes signatures by value (move),
// so a new vector is needed per registration.
std::vector<exec::FunctionSignaturePtr> makeDistanceSignatures() {
  std::vector<exec::FunctionSignaturePtr> signatures;
  for (const auto& elementTypes : {
           std::pair{"array(real)", "array(real)"},
           std::pair{"array(real)", "array(double)"},
           std::pair{"array(double)", "array(real)"},
           std::pair{"array(double)", "array(double)"}}) {
    signatures.push_back(exec::FunctionSignatureBuilder()
                             .returnType("double")
                             .argumentType(elementTypes.first)
                             .argumentType(elementTypes.second)
                             .build());
  }
  return signatures;
}

void registerVectorDistanceFunctions() {
  exec::registerVectorFunction(
      "l2_distance",
      makeDistanceSignatures(),
      std::make_unique<VectorDistanceFunction>(
          static_cast<FloatDistanceFn>(l2Distance),
          static_cast<DoubleDistanceFn>(l2Distance)));

  exec::registerVectorFunction(
      "cosine_distance",
      makeDistanceSignatures(),
      std::make_unique<VectorDistanceFunction>(
          static_cast<FloatDistanceFn>(cosineDistance),
          static_cast<DoubleDistanceFn>(cosineDistance)));

  exec::registerVectorFunction(
      "pangrova_cosine_similarity",
      makeDistanceSignatures(),
      std::make_unique<VectorDistanceFunction>(
          static_cast<FloatDistanceFn>(cosineDistance),
          static_cast<DoubleDistanceFn>(cosineDistance), true));

  exec::registerVectorFunction(
      "inner_product",
      makeDistanceSignatures(),
      std::make_unique<VectorDistanceFunction>(
          static_cast<FloatDistanceFn>(innerProduct),
          static_cast<DoubleDistanceFn>(innerProduct)));
}

}  // namespace pangrova::vector
