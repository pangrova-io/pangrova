#include "engine/velox/plan/RetrievalMergeOperator.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "engine/velox/plan/PhysicalRowKeyEncoder.h"
#include "velox/common/base/Exceptions.h"
#include "velox/exec/Task.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

namespace pangrova::velox {
namespace {

template <typename Vector>
void releaseStorage(Vector& values) {
  Vector empty(values.get_allocator());
  values.swap(empty);
}

void appendLength(retrieval::CandidateString& output, size_t length) {
  uint64_t value = static_cast<uint64_t>(length);
  // Stable keys participate in the final score tie-break.  Never append the
  // host representation here: a little-endian producer and a big-endian
  // producer must derive the same ordering for the same candidate rows.
  for (int shift = 56; shift >= 0; shift -= 8) {
    output.push_back(static_cast<char>((value >> shift) & 0xffU));
  }
}

using PhysicalKeyColumns = std::array<facebook::velox::DecodedVector, 4>;

// Read one key from the batch's already-decoded physical identity columns.
retrieval::CandidateString encodePhysicalStableKey(
    const PhysicalKeyColumns& columns,
    facebook::velox::vector_size_t row,
    RetrievalCandidateMemory& memory) {
  PhysicalRowKeyEncoder<retrieval::CandidateString> key{&memory};
  uint64_t row_position = 0;
  for (size_t ordinal = 0; ordinal < columns.size(); ++ordinal) {
    const auto& value = columns[ordinal];
    VELOX_USER_CHECK(!value.isNullAt(row), "Physical retrieval identity must be non-null");
    if (ordinal == 3) {
      const int64_t position = value.valueAt<int64_t>(row);
      VELOX_USER_CHECK_GE(position, 0, "Physical retrieval position must be nonnegative");
      row_position = static_cast<uint64_t>(position);
    } else {
      const auto text = value.valueAt<facebook::velox::StringView>(row);
      VELOX_USER_CHECK(!text.empty(), "Physical retrieval authority must be nonempty");
      key.appendText(std::string_view(text.data(), text.size()));
    }
  }
  return std::move(key).finish(row_position);
}

}  // namespace

RetrievalMergeOperator::RetrievalMergeOperator(
    int32_t operator_id,
    facebook::velox::exec::DriverCtx* driver_ctx,
    const std::shared_ptr<const RetrievalMergeNode>& node)
    : Operator(
          driver_ctx,
          node->outputType(),
          operator_id,
          node->id(),
          "RetrievalMerge"),
      config_(node->config()),
      memory_(pool(), config_.max_candidate_bytes, config_.task_candidate_grant),
      input_batches_(&memory_),
      row_references_(&memory_),
      candidates_(&memory_),
      selected_(&memory_) {}

void RetrievalMergeOperator::checkpoint() const {
  if (operatorCtx_->task()->isCancelled()) {
    throw std::runtime_error("Retrieval merge task cancelled");
  }
}

bool RetrievalMergeOperator::needsInput() const {
  return !noMoreInput_;
}

void RetrievalMergeOperator::addInput(facebook::velox::RowVectorPtr input) {
  VELOX_USER_CHECK(!noMoreInput_, "RetrievalMerge received input after EOS");
  if (!input || input->size() == 0) {
    return;
  }
  checkpoint();
  uint64_t rows = static_cast<uint64_t>(input->size());
  VELOX_USER_CHECK_LE(
      rows,
      config_.max_candidate_rows -
          std::min<uint64_t>(config_.max_candidate_rows, candidates_.size()),
      "RetrievalMerge candidate row limit exceeded");
  facebook::velox::LazyVector::ensureLoadedRows(
      input, facebook::velox::SelectivityVector(input->size()));
  // A short dictionary can hold a much larger base vector. An unloaded
  // lazy child can report zero bytes until the selected rows are loaded.
  const auto batch_bytes = std::max(input->estimateFlatSize(), input->retainedSize());
  auto retained = std::allocate_shared<RetainedBatch>(
      resource::OwnerAllocator<RetainedBatch>(&memory_), input, memory_, batch_bytes);

  facebook::velox::DecodedVector scores(*input->childAt(config_.score_channel));
  facebook::velox::DecodedVector sources(
      *input->childAt(config_.source_id_channel));

  // A nested dictionary may compose its mappings during decode. Do that
  // once per physical column rather than repeatedly for each candidate row.
  std::optional<PhysicalKeyColumns> physical_key;
  if (config_.physical_identity) {
    auto& columns = physical_key.emplace();
    VELOX_USER_CHECK_EQ(config_.stable_key_channels.size(), columns.size(),
                       "Physical retrieval identity requires four channels");
    for (size_t ordinal = 0; ordinal < columns.size(); ++ordinal) {
      columns[ordinal].decode(*input->childAt(config_.stable_key_channels[ordinal]));
    }
  }

  size_t batch_index = input_batches_.size();
  for (facebook::velox::vector_size_t row = 0; row < input->size(); ++row) {
    if (row % 256 == 0) checkpoint();
    VELOX_USER_CHECK(
        !scores.isNullAt(row) && !sources.isNullAt(row),
        "RetrievalMerge score and source_id must be non-null");
    double score = scores.valueAt<double>(row);
    auto source_view = sources.valueAt<facebook::velox::StringView>(row);
    VELOX_USER_CHECK(
        std::isfinite(score) && !source_view.empty(),
        "RetrievalMerge candidate value violates the canonical contract");
    row_references_.push_back(RowReference{batch_index, row});
    candidates_.push_back(retrieval::PooledCandidate{
        physical_key ? encodePhysicalStableKey(*physical_key, row, memory_)
                     : encodeStableKey(input, row),
        retrieval::CandidateString(source_view.data(), source_view.size(), &memory_),
        score});
  }
  input_batches_.push_back(std::move(retained));
}

retrieval::CandidateString RetrievalMergeOperator::encodeStableKey(
    const facebook::velox::RowVectorPtr& input,
    facebook::velox::vector_size_t row) {
  retrieval::CandidateString result(&memory_);
  for (size_t channel : config_.stable_key_channels) {
    const auto& value = input->childAt(channel);
    if (value->isNullAt(row)) {
      result.push_back('\0');
      continue;
    }
    result.push_back('\1');
    const auto* base = value->wrappedVector();
    const auto index = value->wrappedIndex(row);
    if (base->typeKind() == facebook::velox::TypeKind::VARCHAR ||
        base->typeKind() == facebook::velox::TypeKind::VARBINARY) {
      // A dictionary's display string includes its row index. Identity uses
      // the underlying bytes, including embedded NULs, for every encoding.
      const auto text = base->as<facebook::velox::SimpleVector<facebook::velox::StringView>>()->valueAt(index);
      appendLength(result, text.size());
      result.append(text.data(), text.size());
    } else {
      const auto encoded = base->toString(index);
      appendLength(result, encoded.size());
      result.append(encoded);
    }
  }
  return result;
}

void RetrievalMergeOperator::noMoreInput() {
  Operator::noMoreInput();
  materializeFusion();
}

void RetrievalMergeOperator::materializeFusion() {
  if (fusion_materialized_) {
    return;
  }
  const retrieval::FusionOptions options{
      config_.kind == RetrievalMergeKind::kRrf ? std::optional<uint64_t>(config_.rrf_k) : std::nullopt,
      config_.output_limit, config_.max_candidate_rows, config_.max_fan_in};
  const auto fused = retrieval::RetrievalFusion::rank(
      candidates_, config_.sources, options, memory_, [this] { checkpoint(); });
  selected_.reserve(fused.size());
  for (const auto& row : fused) {
    if (selected_.size() % 256 == 0) checkpoint();
    VELOX_CHECK_LT(row.candidate_index, row_references_.size());
    const auto& reference = row_references_[row.candidate_index];
    selected_.push_back({input_batches_[reference.batch], reference.row, row.score});
  }
  releaseStorage(candidates_);
  releaseStorage(row_references_);
  releaseStorage(input_batches_);
  fusion_materialized_ = true;
}

facebook::velox::RowVectorPtr RetrievalMergeOperator::getOutput() {
  if (!noMoreInput_ || output_offset_ >= selected_.size()) {
    return nullptr;
  }
  size_t count = std::min(
      selected_.size() - output_offset_,
      static_cast<size_t>(outputBatchRows()));
  auto output = buildOutputBatch(output_offset_, count);
  output_offset_ += count;
  if (output_offset_ == selected_.size()) {
    releaseStorage(selected_);
  }
  return output;
}

facebook::velox::RowVectorPtr RetrievalMergeOperator::buildOutputBatch(
    size_t begin,
    size_t count) {
  auto output_type = std::dynamic_pointer_cast<const facebook::velox::RowType>(
      outputType_);
  auto output_size = static_cast<facebook::velox::vector_size_t>(count);
  std::vector<facebook::velox::VectorPtr> children;
  children.reserve(output_type->size());
  for (size_t channel = 0; channel < output_type->size(); ++channel) {
    children.push_back(facebook::velox::BaseVector::create(
        output_type->childAt(channel), output_size, operatorCtx_->pool()));
  }

  for (size_t index = 0; index < count; ++index) {
    if (index % 256 == 0) checkpoint();
    auto& selected = selected_[begin + index];
    auto output_row = static_cast<facebook::velox::vector_size_t>(index);
    for (size_t channel = 0; channel < children.size(); ++channel) {
      children[channel]->copy(
          selected.input->rows->childAt(channel).get(), output_row, selected.row, 1);
    }
    auto* score_vector = children[config_.score_channel]->asFlatVector<double>();
    score_vector->set(output_row, selected.score);
    selected.input.reset();
  }
  return std::make_shared<facebook::velox::RowVector>(
      operatorCtx_->pool(), output_type, facebook::velox::BufferPtr(nullptr),
      output_size, std::move(children));
}

void RetrievalMergeOperator::close() {
  releaseStorage(selected_);
  releaseStorage(candidates_);
  releaseStorage(row_references_);
  releaseStorage(input_batches_);
  Operator::close();
}

bool RetrievalMergeOperator::isFinished() {
  return noMoreInput_ && fusion_materialized_ && output_offset_ >= selected_.size();
}

facebook::velox::exec::BlockingReason RetrievalMergeOperator::isBlocked(
    facebook::velox::ContinueFuture* /*future*/) {
  return facebook::velox::exec::BlockingReason::kNotBlocked;
}

std::unique_ptr<facebook::velox::exec::Operator>
RetrievalMergeTranslator::toOperator(
    facebook::velox::exec::DriverCtx* ctx,
    int32_t id,
    const facebook::velox::core::PlanNodePtr& node) {
  auto merge = std::dynamic_pointer_cast<const RetrievalMergeNode>(node);
  if (!merge) {
    return nullptr;
  }
  return std::make_unique<RetrievalMergeOperator>(id, ctx, merge);
}

void registerRetrievalMergeOperator() {
  facebook::velox::exec::Operator::registerOperator(
      std::make_unique<RetrievalMergeTranslator>());
}

}  // namespace pangrova::velox
