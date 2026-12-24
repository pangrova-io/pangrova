#pragma once
#include "capabilities/capability/NativeCapabilityCatalog.h"
#include "pangrova/protocol/v2/task.pb.h"
#include <string_view>
#include <unordered_set>
#include <cstdint>
#include <stdexcept>

namespace pangrova::jni::retained {
namespace proto = pangrova::protocol::v2;

inline const proto::OperatorBinding* retainedTerminalSink(const proto::TaskRequest& request) {
  const proto::OperatorBinding* sink = nullptr;
  for (const auto& binding : request.operator_bindings()) {
    if (!binding.has_output_artifact()) continue;
    if (sink != nullptr) return nullptr;
    sink = &binding;
  }
  if (sink == nullptr || !sink->output_artifact().has_tabular_output_schema()) return nullptr;
  if (request.operator_bindings_size() == 1) return sink;
  if (!pangrova::capability::isTypedTabularExport(sink->capability()) ||
      sink->output_artifact().tabular_output_logical_types().empty()) return nullptr;
  std::unordered_set<std::string_view> node_ids{sink->plan_node_id()};
  for (const auto& binding : request.operator_bindings()) {
    if (&binding == sink) continue;
    if (!pangrova::capability::isGeneratedValuesBackgroundOverlay(binding.capability()) ||
        binding.plan_node_id().empty() || !node_ids.insert(binding.plan_node_id()).second ||
        binding.has_model() || binding.has_output_artifact() || binding.artifacts_size() != 1 ||
        binding.resources().object_store_write_bytes() != 0) return nullptr;
    const auto& artifact = binding.artifacts(0);
    if (artifact.artifact_type() != "GENERATED_COLUMN_VALUES" ||
        artifact.format().SerializeAsString() !=
            pangrova::capability::generatedValuesArtifactFormat().SerializeAsString() ||
        artifact.row_locator().SerializeAsString() !=
            pangrova::capability::physicalRowLocatorContract().SerializeAsString()) return nullptr;
  }
  return sink;
}


inline uint64_t exactSourceReadGrant(const proto::TaskRequest& request) {
  uint64_t grant = request.resource_grant().object_store_read_bytes();
  const auto* sink = retainedTerminalSink(request);
  if (request.task_kind() == proto::TASK_KIND_BACKGROUND_EXPORT && sink != nullptr &&
      !sink->output_artifact().tabular_output_logical_types().empty()) {
    for (const auto& binding : request.operator_bindings()) {
      const auto reserved = binding.resources().object_store_read_bytes();
      if (reserved > grant) throw std::runtime_error("Typed export binding exceeds its bounded read grant");
      grant -= reserved;
    }
  }
  return grant;
}
}  // namespace pangrova::jni::retained
