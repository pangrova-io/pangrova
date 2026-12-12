#pragma once

#include <jni.h>

namespace pangrova::jni {

// Native worker threads borrow their own JNI environment; the original
// calling Java thread is never detached by this scope.
class JniAttachedEnv {
 public:
  explicit JniAttachedEnv(JavaVM* vm) : vm_(vm) {
    const auto status = vm_->GetEnv(reinterpret_cast<void**>(&env_), JNI_VERSION_1_8);
    if (status == JNI_EDETACHED) {
      attached_ = vm_->AttachCurrentThreadAsDaemon(reinterpret_cast<void**>(&env_), nullptr) == JNI_OK;
      if (!attached_) env_ = nullptr;
    } else if (status != JNI_OK) {
      env_ = nullptr;
    }
  }

  JniAttachedEnv(const JniAttachedEnv&) = delete;
  JniAttachedEnv& operator=(const JniAttachedEnv&) = delete;
  ~JniAttachedEnv() { if (attached_) vm_->DetachCurrentThread(); }
  JNIEnv* get() const { return env_; }

 private:
  JavaVM* vm_;
  JNIEnv* env_ = nullptr;
  bool attached_ = false;
};

}  // namespace pangrova::jni
