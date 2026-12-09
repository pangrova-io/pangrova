#pragma once

#include <jni.h>

#include <string>

#include "engine/resource/NativeMultipartTransfer.h"

namespace pangrova::jni {

// A single issued task's callback and exact object ordinal. No process-global
// default or fallback can supply another task's journal.
class JniNativeMultipartJournal final : public resource::NativeMultipartJournal {
 public:
  JniNativeMultipartJournal(JNIEnv* env, jobject callbacks, uint32_t ordinal);
  ~JniNativeMultipartJournal() override;
  JniNativeMultipartJournal(const JniNativeMultipartJournal&) = delete;
  JniNativeMultipartJournal& operator=(const JniNativeMultipartJournal&) = delete;

  resource::NativeMultipartState reserve(const resource::ArtifactObjectDraft& draft,
      uint32_t ordinal) override;
  resource::NativeMultipartState load(uint32_t ordinal) override;
  void beginInitiation() override;
  void recordUpload(const resource::NativeMultipartUploadReceipt& receipt) override;
  void beginPart(uint32_t number) override;
  void recordPart(const resource::NativeMultipartPartReceipt& receipt) override;
  std::vector<resource::NativeMultipartPartReceipt> partsAfter(uint32_t after) override;
  void beginCompletion() override;
  void recordCompletion(const resource::NativeMultipartCompletionReceipt& receipt) override;
  void recordVerified(const resource::NativeMultipartReadback& receipt) override;
  void beginAbort() override;
  void recordAbort(const resource::NativeMultipartUploadReceipt& receipt) override;

 private:
  void requireOrdinal(uint32_t ordinal) const;
  resource::NativeMultipartState snapshot(JNIEnv* env, jobject state);
  void simple(jmethodID method);

  JavaVM* vm_ = nullptr;
  jobject callbacks_ = nullptr;
  uint32_t ordinal_;
  std::string uploadId_;
  struct Methods {
    jmethodID reserve, load, beginInitiation, recordUpload, beginPart, recordPart, partsAfter,
        beginCompletion, recordCompletion, recordVerified, beginAbort, recordAbort;
  } methods_{};
};

}  // namespace pangrova::jni
