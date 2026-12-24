#pragma once
#include <cstddef>
#include <memory>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include "pangrova/protocol/v2/plan_extension.pb.h"
#include "velox/core/PlanNode.h"
namespace pangrova::velox {
namespace vx=facebook::velox;
enum class TemporalStage { kReferenceBudget, kObservationBudget, kIntervals, kSweep };
/** Each extension stage is unary. LocalMerge owns the two-input queue/sort lifecycle. */
class TemporalMatchNode final : public vx::core::PlanNode {
 public:
  TemporalMatchNode(const vx::core::PlanNodeId& id, protocol::v2::TemporalMatchDetail config,
      size_t referenceWidth, size_t payloadWidth, vx::RowTypePtr output, vx::core::PlanNodePtr input,
      TemporalStage stage, vx::core::PlanNodeId bridgeId)
      : PlanNode(id), config_(std::move(config)), reference_width_(referenceWidth),
        payload_width_(payloadWidth), output_(std::move(output)), inputs_{std::move(input)},
        stage_(stage), bridge_id_(std::move(bridgeId)) {}
  const vx::RowTypePtr& outputType() const override {return output_;}
  const std::vector<vx::core::PlanNodePtr>& sources() const override {return inputs_;}
  std::string_view name() const override {return "TemporalMatch";}
  bool requiresSingleThread() const override {return true;}
  const auto& config() const {return config_;}
  size_t referenceWidth() const {return reference_width_;}
  size_t payloadWidth() const {return payload_width_;}
  TemporalStage stage() const {return stage_;}
  const auto& bridgeId() const {return bridge_id_;}
 private:
  void addDetails(std::stringstream& stream) const override {
    stream << "stage=" << static_cast<int>(stage_) << ",mode=" << static_cast<int>(config_.mode())
           << ",groups=" << config_.group_keys_size() << ",maxRows=" << config_.max_input_rows()
           << ",maxBytes=" << config_.max_input_bytes();
  }
  protocol::v2::TemporalMatchDetail config_;
  size_t reference_width_,payload_width_;
  vx::RowTypePtr output_;
  std::vector<vx::core::PlanNodePtr> inputs_;
  TemporalStage stage_;
  vx::core::PlanNodeId bridge_id_;
};
void registerTemporalMatchOperator();
}
