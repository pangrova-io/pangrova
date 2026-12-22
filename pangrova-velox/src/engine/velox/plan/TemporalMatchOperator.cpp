#include "engine/velox/plan/TemporalMatchOperator.h"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <utility>

#include "capabilities/temporal/TemporalObservationIndex.h"
#include "velox/common/base/Exceptions.h"
#include "velox/exec/Operator.h"
#include "velox/exec/Task.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SelectivityVector.h"

namespace pangrova::velox {
namespace {
namespace vx = facebook::velox;

struct MatchedRow {
  size_t batch;
  vx::vector_size_t index;
};

struct Reference {
  MatchedRow row;
  std::optional<temporal::TemporalEventKey> key;
};

class TemporalMatchOperator final : public vx::exec::Operator {
 public:
  TemporalMatchOperator(int32_t id, vx::exec::DriverCtx* ctx, std::shared_ptr<const TemporalMatchNode> node)
      : Operator(ctx, node->outputType(), id, node->id(), "TemporalMatch"), node_(std::move(node)) {}

  bool needsInput() const override { return !noMoreInput_; }
  bool isFinished() override { return noMoreInput_ && next_reference_ == references_.size(); }
  vx::exec::BlockingReason isBlocked(vx::ContinueFuture*) override {
    return vx::exec::BlockingReason::kNotBlocked;
  }

  void addInput(vx::RowVectorPtr input) override {
    VELOX_USER_CHECK(!noMoreInput_, "TemporalMatch cannot accept a batch after end-of-stream");
    if (!input || input->size() == 0) {
      return;
    }
    checkpoint();
    const auto rows = static_cast<uint64_t>(input->size());
    const auto& config = node_->config();
    VELOX_USER_CHECK_LE(rows, config.max_input_rows() - input_rows_, "TemporalMatch input row limit exceeded");
    vx::LazyVector::ensureLoadedRows(input, vx::SelectivityVector(input->size()));
    const auto bytes = std::max(input->estimateFlatSize(), input->retainedSize());
    // Account for both physical buffers and the bounded correlation metadata.
    const auto keyBudget = rows * 256;
    VELOX_USER_CHECK_LE(bytes, config.max_input_bytes() - input_bytes_, "TemporalMatch input byte limit exceeded");
    VELOX_USER_CHECK_LE(keyBudget, config.max_input_bytes() - input_bytes_ - bytes,
                       "TemporalMatch correlation byte limit exceeded");
    input_rows_ += rows;
    input_bytes_ += bytes + keyBudget;
    addRows(input);
    input_batch_bytes_.push_back(bytes);
    inputs_.push_back(std::move(input));
  }

  void noMoreInput() override {
    Operator::noMoreInput();
    checkpoint();
    index_.emplace(std::move(observations_), node_->config().group_keys_size(),
                   node_->config().max_input_rows(), [this] { checkpoint(); });
    if (references_.empty()) {
      releaseInput();
    }
  }

  vx::RowVectorPtr getOutput() override {
    if (!noMoreInput_ || next_reference_ >= references_.size()) {
      return nullptr;
    }
    const auto& config = node_->config();
    const auto mode = config.mode() == protocol::v2::TEMPORAL_MATCH_MODE_AT_OR_BEFORE
        ? temporal::TemporalLookupMode::kAtOrBefore : temporal::TemporalLookupMode::kNearest;
    std::vector<std::pair<MatchedRow, std::optional<MatchedRow>>> output;
    const auto limit = std::max<size_t>(1, std::min<size_t>(outputBatchRows(), 256));
    output.reserve(limit);
    uint64_t outputEstimate = 0;
    while (next_reference_ < references_.size() && output.size() < limit) {
      if (next_reference_ % 128 == 0) checkpoint();
      const auto& reference = references_[next_reference_];
      auto match = reference.key ? index_->find(*reference.key, mode, config.tolerance_ns()) : std::nullopt;
      if (match || config.left_outer()) {
        auto observation = match ? std::optional<MatchedRow>{observation_rows_.at(*match)} : std::nullopt;
        // A selected row is at most its entire retained physical batch. Use
        // that conservative bound, not the input's average row width: one
        // observation may otherwise be copied to hundreds of output rows.
        auto rowEstimate = input_batch_bytes_.at(reference.row.batch);
        if (observation && observation->batch != reference.row.batch) {
          rowEstimate += input_batch_bytes_.at(observation->batch);
        }
        if (rowEstimate > config.max_input_bytes() - outputEstimate) {
          VELOX_CHECK(!output.empty(), "TemporalMatch single row exceeds charged input bytes");
          break;
        }
        outputEstimate += rowEstimate;
        output.emplace_back(reference.row, observation);
      }
      ++next_reference_;
    }

    auto rows = output.empty() ? nullptr : buildOutput(output);
    if (next_reference_ == references_.size()) {
      releaseInput();
      next_reference_ = 0;
    }
    return rows;
  }

  void close() override {
    releaseInput();
    next_reference_ = 0;
    Operator::close();
  }

 private:
  void addRows(const vx::RowVectorPtr& input) {
    const auto& config = node_->config();
    const auto left = node_->referenceWidth();
    const auto referenceTime = vx::DecodedVector(*input->childAt(config.reference_time_ordinal()));
    const auto observationTime = vx::DecodedVector(*input->childAt(left + config.observation_time_ordinal()));
    const auto sequence = vx::DecodedVector(*input->childAt(left + config.observation_sequence_ordinal()));
    const auto id = vx::DecodedVector(*input->childAt(left + config.observation_id_ordinal()));
    const auto side = vx::DecodedVector(*input->childAt(node_->outputType()->size()));
    std::vector<std::unique_ptr<vx::DecodedVector>> referenceKeys, observationKeys;
    for (const auto& group : config.group_keys()) {
      referenceKeys.emplace_back(std::make_unique<vx::DecodedVector>(*input->childAt(group.reference_ordinal())));
      observationKeys.emplace_back(
          std::make_unique<vx::DecodedVector>(*input->childAt(left + group.observation_ordinal())));
    }
    for (vx::vector_size_t row = 0; row < input->size(); ++row) {
      if (row % 128 == 0) checkpoint();
      VELOX_CHECK(!side.isNullAt(row), "TemporalMatch internal side marker cannot be null");
      const MatchedRow source{inputs_.size(), row};
      if (!side.valueAt<bool>(row)) {
        references_.push_back({source, eventKey(referenceKeys, referenceTime, row)});
        continue;
      }
      auto key = eventKey(observationKeys, observationTime, row);
      if (!key) continue;
      VELOX_USER_CHECK(!sequence.isNullAt(row) && !id.isNullAt(row),
                       "TemporalMatch observation requires stable sequence and ID");
      observations_.push_back({std::move(*key), sequence.valueAt<int64_t>(row), id.valueAt<int64_t>(row),
          observation_rows_.size()});
      observation_rows_.push_back(source);
    }
  }

  static std::optional<temporal::TemporalEventKey> eventKey(
      const std::vector<std::unique_ptr<vx::DecodedVector>>& groups, const vx::DecodedVector& time,
      vx::vector_size_t row) {
    if (time.isNullAt(row)) return std::nullopt;
    std::vector<int64_t> key;
    key.reserve(groups.size());
    for (const auto& group : groups) {
      if (group->isNullAt(row)) return std::nullopt;
      key.push_back(group->valueAt<int64_t>(row));
    }
    return temporal::TemporalEventKey{std::move(key), time.valueAt<int64_t>(row)};
  }

  vx::RowVectorPtr buildOutput(const std::vector<std::pair<MatchedRow, std::optional<MatchedRow>>>& rows) {
    auto size = static_cast<vx::vector_size_t>(rows.size());
    auto type = node_->outputType();
    std::vector<vx::VectorPtr> children;
    children.reserve(type->size());
    for (size_t channel = 0; channel < type->size(); ++channel) {
      auto values = vx::BaseVector::create(type->childAt(channel), size, pool());
      for (vx::vector_size_t output = 0; output < size; ++output) {
        const auto& [reference, observation] = rows[output];
        if (channel >= node_->referenceWidth() && !observation) {
          values->setNull(output, true);
          continue;
        }
        const auto& source = channel < node_->referenceWidth() ? reference : *observation;
        values->copy(inputs_[source.batch]->childAt(channel).get(), output, source.index, 1);
      }
      children.emplace_back(std::move(values));
    }
    return std::make_shared<vx::RowVector>(pool(), type, vx::BufferPtr(nullptr), size, std::move(children));
  }

  void releaseInput() {
    index_.reset();
    decltype(observations_)().swap(observations_);
    decltype(observation_rows_)().swap(observation_rows_);
    decltype(references_)().swap(references_);
    decltype(inputs_)().swap(inputs_);
    decltype(input_batch_bytes_)().swap(input_batch_bytes_);
  }

  void checkpoint() const {
    if (operatorCtx_->task()->isCancelled()) throw std::runtime_error("TemporalMatch task cancelled");
  }

  const std::shared_ptr<const TemporalMatchNode> node_;
  std::vector<vx::RowVectorPtr> inputs_;
  std::vector<uint64_t> input_batch_bytes_;
  std::vector<Reference> references_;
  std::vector<temporal::TemporalObservation> observations_;
  std::vector<MatchedRow> observation_rows_;
  std::optional<temporal::TemporalObservationIndex> index_;
  uint64_t input_rows_{0};
  uint64_t input_bytes_{0};
  size_t next_reference_{0};
};

class TemporalMatchTranslator final : public vx::exec::Operator::PlanNodeTranslator {
 public:
  std::unique_ptr<vx::exec::Operator> toOperator(
      vx::exec::DriverCtx* ctx, int32_t id, const vx::core::PlanNodePtr& node) override {
    auto match = std::dynamic_pointer_cast<const TemporalMatchNode>(node);
    return match ? std::make_unique<TemporalMatchOperator>(id, ctx, std::move(match)) : nullptr;
  }
};

} // namespace

void registerTemporalMatchOperator() {
  vx::exec::Operator::registerOperator(std::make_unique<TemporalMatchTranslator>());
}

} // namespace pangrova::velox
