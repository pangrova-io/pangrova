#pragma once

namespace pangrova::executor {

struct TaskExecutorConfig;

// Attach process-local exact source owners only at admitted Worker-local
// executor creation, after the common parser resolves original deployments.
void attachOriginalSelectedLanceReads(TaskExecutorConfig& config);

}  // namespace pangrova::executor
