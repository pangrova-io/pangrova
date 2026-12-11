#include "jni/callback/JniOrdinaryFileCustody.h"
#include "jni/JniAttachedEnv.h"
#include "jni/JniEntryPoints.h"

#include <limits>
#include <stdexcept>

namespace pangrova::jni {
namespace {
constexpr size_t kMaxMetadata = 16 * 1024;

void check(JNIEnv* env) {
  if (!env || env->ExceptionCheck()) {
    if (env) env->ExceptionClear();
    throw std::runtime_error("Original ordinary file callback did not return a durable receipt");
  }
}

jmethodID method(JNIEnv* env, jclass type, const char* name, const char* signature) {
  auto id = env->GetMethodID(type, name, signature);
  check(env);
  if (!id) throw std::runtime_error("Original ordinary file callback method is unavailable");
  return id;
}

jbyteArray bytes(JNIEnv* env, const std::string& input) {
  if (input.empty() || input.size() > kMaxMetadata) throw std::invalid_argument("Bounded custody metadata required");
  auto array = env->NewByteArray(static_cast<jsize>(input.size()));
  check(env);
  if (!array) throw std::bad_alloc();
  env->SetByteArrayRegion(array, 0, static_cast<jsize>(input.size()),
      reinterpret_cast<const jbyte*>(input.data()));
  check(env);
  return array;
}

jlong size(const resource::FileContentIdentity& content) {
  if (!content.size || content.size > static_cast<uint64_t>(std::numeric_limits<jlong>::max())
      || content.sha256.size() != 32) {
    throw std::invalid_argument("Closed ordinary file facts are incomplete");
  }
  return static_cast<jlong>(content.size);
}

std::string readBytes(JNIEnv* env, jbyteArray value) {
  if (!value) throw std::runtime_error("No original receipt value");
  const auto count = env->GetArrayLength(value);
  check(env);
  if (count < 0 || static_cast<size_t>(count) > kMaxMetadata) throw std::runtime_error("Oversized original receipt");
  std::string result(static_cast<size_t>(count), '\0');
  if (count) env->GetByteArrayRegion(value, 0, count, reinterpret_cast<jbyte*>(result.data()));
  check(env);
  return result;
}

std::string phase(JNIEnv* env, jstring value) {
  if (!value) throw std::runtime_error("Original receipt phase is missing");
  const char* text = env->GetStringUTFChars(value, nullptr);
  check(env);
  if (!text) throw std::runtime_error("Original receipt phase is unavailable");
  std::string result;
  try {
    result = text;
  } catch (...) {
    env->ReleaseStringUTFChars(value, text);
    throw;
  }
  env->ReleaseStringUTFChars(value, text);
  return result;
}
}  // namespace

JniOrdinaryFileCustody::JniOrdinaryFileCustody(JNIEnv* env, jobject callbacks) {
  if (!env || !callbacks || env->GetJavaVM(&vm_) != JNI_OK) {
    throw std::invalid_argument("Missing original task-local custody callback");
  }
  JniLocalFrameGuard frame(env, 4);
  if (!frame.valid()) throw std::runtime_error("Cannot retain original custody callback methods");
  auto type = env->GetObjectClass(callbacks);
  check(env);
  constexpr auto signature = "(J[B)Lorg/pangrova/worker/jni/NativeOrdinaryFileCallbacks$StartReceipt;";
  methods_[0] = {method(env, type, "startData", "(IJ[B)Lorg/pangrova/worker/jni/NativeOrdinaryFileCallbacks$StartReceipt;"),
      method(env, type, "acknowledgeData", "(IJ[B[B)V"), method(env, type, "confirmData", "(IJ[B[B[B)V")};
  methods_[1] = {method(env, type, "startTransaction", signature),
      method(env, type, "acknowledgeTransaction", "(J[B[B)V"),
      method(env, type, "confirmTransaction", "(J[B[B[B)V")};
  methods_[2] = {method(env, type, "startEmptyTransaction", signature),
      method(env, type, "acknowledgeEmptyTransaction", "(J[B[B)V"),
      method(env, type, "confirmEmptyTransaction", "(J[B[B[B)V")};
  callbacks_ = env->NewGlobalRef(callbacks);
  check(env);
  if (!callbacks_) throw std::runtime_error("Cannot retain the original task custody owner");
}

JniOrdinaryFileCustody::~JniOrdinaryFileCustody() {
  if (!callbacks_) return;
  JniAttachedEnv thread(vm_);
  if (auto* env = thread.get()) env->DeleteGlobalRef(callbacks_);
}

const JniOrdinaryFileCustody::Methods& JniOrdinaryFileCustody::methods(Role role) const {
  switch (role) {
    case Role::Data: return methods_[0];
    case Role::Transaction: return methods_[1];
    case Role::EmptyTransaction: return methods_[2];
  }
  throw std::invalid_argument("Original custody role is missing");
}

resource::OrdinaryFileCustody::Start JniOrdinaryFileCustody::start(
    Role role, uint32_t ordinal, const resource::FileContentIdentity& content) {
  JniAttachedEnv thread(vm_);
  auto* env = thread.get();
  check(env);
  JniLocalFrameGuard frame(env, 8);
  if (!frame.valid()) throw std::runtime_error("No original custody callback frame");
  if (ordinal >= 256 || (role != Role::Data && ordinal != 0)) {
    throw std::invalid_argument("Invalid original custody ordinal");
  }
  auto result = role == Role::Data
      ? env->CallObjectMethod(callbacks_, methods(role).start, static_cast<jint>(ordinal), size(content), bytes(env, content.sha256))
      : env->CallObjectMethod(callbacks_, methods(role).start, size(content), bytes(env, content.sha256));
  check(env);
  if (!result) throw std::runtime_error("No original file receipt");
  auto type = env->GetObjectClass(result);
  check(env);
  auto name = static_cast<jstring>(env->CallObjectMethod(result, method(env, type, "phaseName", "()Ljava/lang/String;")));
  check(env);
  auto raw = static_cast<jbyteArray>(env->CallObjectMethod(result, method(env, type, "revisionBytes", "()[B")));
  check(env);
  const auto value = phase(env, name);
  const auto encoded = readBytes(env, raw);
  Start receipt{};
  if (value == "PUT_ONCE" || value == "UNCERTAIN") {
    if (!encoded.empty()) throw std::runtime_error("Unexpected original provider version");
    receipt.phase = value == "PUT_ONCE" ? Phase::PutOnce : Phase::Uncertain;
  } else if (value == "ACKNOWLEDGED" || value == "VERIFIED") {
    if (encoded.empty() || !receipt.revision.ParseFromString(encoded)) {
      throw std::runtime_error("Missing original immutable provider revision");
    }
    receipt.phase = value == "ACKNOWLEDGED" ? Phase::Acknowledged : Phase::Verified;
  } else {
    throw std::runtime_error("Unknown original receipt phase");
  }
  return receipt;
}

void JniOrdinaryFileCustody::acknowledge(Role role, uint32_t ordinal, const resource::FileContentIdentity& content,
    const protocol::v2::ExactObjectRevisionRef& revision) {
  JniAttachedEnv thread(vm_);
  auto* env = thread.get();
  check(env);
  JniLocalFrameGuard frame(env, 5);
  if (!frame.valid()) throw std::runtime_error("No original custody callback frame");
  if (ordinal >= 256 || (role != Role::Data && ordinal != 0)) throw std::invalid_argument("Invalid original custody ordinal");
  if (role == Role::Data) {
    env->CallVoidMethod(callbacks_, methods(role).acknowledge, static_cast<jint>(ordinal), size(content),
        bytes(env, content.sha256), bytes(env, revision.SerializeAsString()));
  } else {
    env->CallVoidMethod(callbacks_, methods(role).acknowledge, size(content),
        bytes(env, content.sha256), bytes(env, revision.SerializeAsString()));
  }
  check(env);
}

void JniOrdinaryFileCustody::confirm(Role role, uint32_t ordinal, const resource::FileContentIdentity& content,
    const protocol::v2::ExactObjectRevisionRef& revision, const std::string& observedSha256) {
  if (observedSha256.size() != 32 || observedSha256 != content.sha256) {
    throw std::runtime_error("Original independent readback does not match closed facts");
  }
  JniAttachedEnv thread(vm_);
  auto* env = thread.get();
  check(env);
  JniLocalFrameGuard frame(env, 6);
  if (!frame.valid()) throw std::runtime_error("No original custody callback frame");
  if (ordinal >= 256 || (role != Role::Data && ordinal != 0)) throw std::invalid_argument("Invalid original custody ordinal");
  if (role == Role::Data) {
    env->CallVoidMethod(callbacks_, methods(role).confirm, static_cast<jint>(ordinal), size(content),
        bytes(env, content.sha256), bytes(env, revision.SerializeAsString()), bytes(env, observedSha256));
  } else {
    env->CallVoidMethod(callbacks_, methods(role).confirm, size(content),
        bytes(env, content.sha256), bytes(env, revision.SerializeAsString()), bytes(env, observedSha256));
  }
  check(env);
}
}  // namespace pangrova::jni
