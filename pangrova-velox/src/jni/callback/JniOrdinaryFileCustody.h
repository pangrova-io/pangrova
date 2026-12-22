#pragma once

#include "engine/resource/OrdinaryFileCustody.h"

#include <array>
#include <jni.h>

namespace pangrova::jni {

// The Java callback is retained only by the exact Native executor created
// from the original admitted TaskRequest; no global/tenant writer lookup.
class JniOrdinaryFileCustody final : public resource::OrdinaryFileCustody {
 public:
  JniOrdinaryFileCustody(JNIEnv* env, jobject callbacks);
  ~JniOrdinaryFileCustody() override;
  JniOrdinaryFileCustody(const JniOrdinaryFileCustody&) = delete;
  JniOrdinaryFileCustody& operator=(const JniOrdinaryFileCustody&) = delete;

  Start start(Role role, uint32_t ordinal, const resource::FileContentIdentity& content) override;
  void acknowledge(Role role, uint32_t ordinal, const resource::FileContentIdentity& content,
      const protocol::v2::ExactObjectRevisionRef& revision) override;
  void confirm(Role role, uint32_t ordinal, const resource::FileContentIdentity& content,
      const protocol::v2::ExactObjectRevisionRef& revision, const std::string& observedSha256) override;

 private:
  struct Methods { jmethodID start, acknowledge, confirm; };
  JavaVM* vm_ = nullptr;
  jobject callbacks_ = nullptr;
  std::array<Methods, 3> methods_{};
  const Methods& methods(Role role) const;
};
}  // namespace pangrova::jni
