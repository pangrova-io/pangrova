#pragma once

#include <cstdint>

#include "engine/resource/FileContentIdentity.h"
#include "pangrova/protocol/v2/common.pb.h"

namespace pangrova::resource {

// Metadata-only process-local view of the original task synchronous receipts.
// It confers no identity or provider permission independently of the bound
// Worker/Coordinator transport. This owner must be retained by the actual task.
class OrdinaryFileCustody {
 public:
  enum class Phase { PutOnce, Uncertain, Acknowledged, Verified };
  enum class Role { Data, Transaction, EmptyTransaction };
  struct Start {
    Phase phase;
    protocol::v2::ExactObjectRevisionRef revision;
  };

  virtual ~OrdinaryFileCustody() = default;
  virtual Start start(Role role, uint32_t ordinal, const FileContentIdentity& content) = 0;
  virtual void acknowledge(Role role, uint32_t ordinal, const FileContentIdentity& content,
      const protocol::v2::ExactObjectRevisionRef& revision) = 0;
  virtual void confirm(Role role, uint32_t ordinal, const FileContentIdentity& content,
      const protocol::v2::ExactObjectRevisionRef& revision,
      const std::string& observedSha256) = 0;
};

}  // namespace pangrova::resource
