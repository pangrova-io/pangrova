#include "jni/callback/JniNativeMultipartJournal.h"

#include <stdexcept>
#include <string_view>
#include <utility>

namespace pangrova::jni {
namespace {
using namespace resource;

constexpr size_t kMaximumTargetBytes = 8192;
constexpr size_t kMaximumReceiptBytes = 1024;
constexpr jsize kMaximumPartsPage = 8;

// The JVM exception is not a provider receipt; never continue a mutation on
// an inferred response. Avoid logging credential-bearing Java diagnostics.
void check(JNIEnv* env) {
  if (env->ExceptionCheck() == JNI_TRUE) {
    env->ExceptionClear();
    throw std::runtime_error("Native multipart control callback did not return its committed acknowledgement");
  }
}

class AttachedEnv final {
 public:
  explicit AttachedEnv(JavaVM* vm) : vm_(vm) {
    const auto status = vm_->GetEnv(reinterpret_cast<void**>(&env_), JNI_VERSION_1_8);
    if (status == JNI_EDETACHED) {
      attached_ = vm_->AttachCurrentThreadAsDaemon(reinterpret_cast<void**>(&env_), nullptr) == JNI_OK;
      if (!attached_) env_ = nullptr;
    } else if (status != JNI_OK) {
      env_ = nullptr;
    }
  }
  ~AttachedEnv() { if (attached_) vm_->DetachCurrentThread(); }
  JNIEnv* get() const { return env_; }
  AttachedEnv(const AttachedEnv&) = delete;
  AttachedEnv& operator=(const AttachedEnv&) = delete;

 private:
  JavaVM* vm_;
  JNIEnv* env_ = nullptr;
  bool attached_ = false;
};

class Call final {
 public:
  explicit Call(JavaVM* vm) : attached_(vm), env_(attached_.get()) {
    if (!env_) throw std::runtime_error("Native multipart callback thread unavailable");
    if (env_->PushLocalFrame(64) != JNI_OK) {
      check(env_);
      throw std::runtime_error("Native multipart callback local frame unavailable");
    }
  }
  ~Call() { env_->PopLocalFrame(nullptr); }
  JNIEnv* env() const { return env_; }
  Call(const Call&) = delete;
  Call& operator=(const Call&) = delete;

 private:
  AttachedEnv attached_;
  JNIEnv* env_;
};

jmethodID method(JNIEnv* env, jclass type, const char* name, const char* descriptor) {
  auto value = env->GetMethodID(type, name, descriptor);
  check(env);
  if (!value) throw std::runtime_error("Native multipart callback method unavailable");
  return value;
}

jbyteArray bytes(JNIEnv* env, std::string_view input, size_t maximum) {
  if (input.size() > maximum) throw std::invalid_argument("Native multipart callback value exceeds its bound");
  auto value = env->NewByteArray(static_cast<jsize>(input.size()));
  check(env);
  if (!value) throw std::runtime_error("Native multipart callback allocation failed");
  if (!input.empty()) {
    env->SetByteArrayRegion(value, 0, static_cast<jsize>(input.size()),
        reinterpret_cast<const jbyte*>(input.data()));
    check(env);
  }
  return value;
}

std::string readBytes(JNIEnv* env, jobject object, jmethodID getter, size_t maximum) {
  auto value = static_cast<jbyteArray>(env->CallObjectMethod(object, getter));
  check(env);
  if (!value) throw std::runtime_error("Native multipart callback returned no bounded value");
  jsize length = env->GetArrayLength(value);
  check(env);
  if (length < 0 || static_cast<size_t>(length) > maximum) {
    throw std::runtime_error("Native multipart callback returned oversized metadata");
  }
  std::string result(static_cast<size_t>(length), '\0');
  if (length > 0) {
    env->GetByteArrayRegion(value, 0, length, reinterpret_cast<jbyte*>(result.data()));
    check(env);
  }
  env->DeleteLocalRef(value);
  return result;
}

std::string readBytes(JNIEnv* env, jobject object, jclass type, const char* name, size_t maximum) {
  return readBytes(env, object, method(env, type, name, "()[B"), maximum);
}

uint64_t readSize(JNIEnv* env, jobject object, jmethodID getter) {
  auto value = env->CallLongMethod(object, getter);
  check(env);
  if (value <= 0) throw std::runtime_error("Native multipart callback returned invalid size");
  return static_cast<uint64_t>(value);
}

uint32_t readCount(JNIEnv* env, jobject object, jmethodID getter) {
  auto value = env->CallIntMethod(object, getter);
  check(env);
  if (value < 0) throw std::runtime_error("Native multipart callback returned invalid count");
  return static_cast<uint32_t>(value);
}

NativeMultipartPhase phase(std::string_view value) {
  if (value == "RESERVED") return NativeMultipartPhase::RESERVED;
  if (value == "INITIATING") return NativeMultipartPhase::INITIATING;
  if (value == "UPLOADING") return NativeMultipartPhase::UPLOADING;
  if (value == "PART_ISSUED") return NativeMultipartPhase::PART_ISSUED;
  if (value == "COMPLETING") return NativeMultipartPhase::COMPLETING;
  if (value == "COMPLETED") return NativeMultipartPhase::COMPLETED;
  if (value == "ABORTING") return NativeMultipartPhase::ABORTING;
  if (value == "ABORTED") return NativeMultipartPhase::ABORTED;
  throw std::logic_error("Unknown Native multipart journal phase");
}

ArtifactObjectProvider provider(std::string_view value) {
  if (value == "S3") return ArtifactObjectProvider::S3;
  if (value == "OSS") return ArtifactObjectProvider::OSS;
  throw std::logic_error("Unknown Native multipart original provider");
}

std::string_view providerName(ArtifactObjectProvider value) {
  switch (value) {
    case ArtifactObjectProvider::S3: return "S3";
    case ArtifactObjectProvider::OSS: return "OSS";
  }
  throw std::logic_error("Unknown Native multipart original provider");
}
}  // namespace

JniNativeMultipartJournal::JniNativeMultipartJournal(JNIEnv* env, jobject callbacks, uint32_t ordinal)
    : ordinal_(ordinal) {
  if (!env || !callbacks || ordinal_ >= 1024 || env->GetJavaVM(&vm_) != JNI_OK) {
    throw std::invalid_argument("Native multipart callback requires its exact task owner");
  }
  auto type = env->GetObjectClass(callbacks);
  check(env);
  if (!type) throw std::runtime_error("Native multipart callback class unavailable");
  try {
    methods_ = {
        method(env, type, "reserve", "(I[B[BJ)Lorg/pangrova/worker/jni/NativeMultipartCallbacks$Snapshot;"),
        method(env, type, "load", "(I)Lorg/pangrova/worker/jni/NativeMultipartCallbacks$Snapshot;"),
        method(env, type, "beginInitiation", "(I)V"),
        method(env, type, "recordUpload", "(I[B)V"),
        method(env, type, "beginPart", "(II)V"),
        method(env, type, "recordPart", "(I[BIJ[B)V"),
        method(env, type, "partsAfter", "(II)[Lorg/pangrova/worker/jni/NativeMultipartCallbacks$PartReceipt;"),
        method(env, type, "beginCompletion", "(I)V"),
        method(env, type, "recordCompletion", "(I[B[B[B)V"),
        method(env, type, "recordVerified", "(I[B[B[BJ[B)V"),
        method(env, type, "beginAbort", "(I)V"),
        method(env, type, "recordAbort", "(I[B)V")};
  } catch (...) {
    env->DeleteLocalRef(type);
    throw;
  }
  env->DeleteLocalRef(type);
  callbacks_ = env->NewGlobalRef(callbacks);
  check(env);
  if (!callbacks_) throw std::runtime_error("Native multipart callback could not be retained");
}

JniNativeMultipartJournal::~JniNativeMultipartJournal() {
  AttachedEnv attached(vm_);
  if (auto* env = attached.get()) env->DeleteGlobalRef(callbacks_);
}

void JniNativeMultipartJournal::requireOrdinal(uint32_t ordinal) const {
  if (ordinal != ordinal_) throw std::logic_error("Multipart callback belongs to another original ordinal");
}

NativeMultipartState JniNativeMultipartJournal::snapshot(JNIEnv* env, jobject state) {
  if (!state) throw std::runtime_error("Native multipart callback returned no original state");
  auto type = env->GetObjectClass(state);
  check(env);
  NativeMultipartTarget target{readBytes(env, state, type, "target", kMaximumTargetBytes),
      readSize(env, state, method(env, type, "size", "()J"))};
  auto digest = readBytes(env, state, type, "sha256", 32);
  auto storedPhase = phase(readBytes(env, state, type, "phase", 32));
  auto upload = readBytes(env, state, type, "upload", kMaximumReceiptBytes);
  auto version = readBytes(env, state, type, "version", kMaximumReceiptBytes);
  auto etag = readBytes(env, state, type, "completionEtag", kMaximumReceiptBytes);
  auto verifiedProvider = readBytes(env, state, type, "verifiedProvider", 16);
  auto verifiedDigest = readBytes(env, state, type, "verifiedSha256", 32);
  NativeMultipartState out{target, std::move(digest), storedPhase, {},
      readCount(env, state, method(env, type, "acknowledgedParts", "()I")), {}};
  if (!upload.empty()) out.upload = NativeMultipartUploadReceipt{target, upload};
  if (!version.empty() || !etag.empty()) {
    if (!out.upload || version.empty() || etag.empty()) throw std::logic_error("Original completion is incomplete");
    out.completion = NativeMultipartCompletionReceipt{*out.upload, version, etag};
  }
  if (!verifiedProvider.empty() || !verifiedDigest.empty()) {
    if (!out.completion || verifiedDigest.size() != 32) throw std::logic_error("Original readback is incomplete");
    out.verification = NativeMultipartReadback{provider(verifiedProvider), target, version, verifiedDigest};
  }
  uploadId_ = std::move(upload);
  return out;
}

NativeMultipartState JniNativeMultipartJournal::reserve(const ArtifactObjectDraft& draft, uint32_t ordinal) {
  requireOrdinal(ordinal);
  Call call(vm_);
  auto* env = call.env();
  auto uri = bytes(env, draft.uri(), kMaximumTargetBytes);
  auto sha = bytes(env, draft.content().sha256, 32);
  auto result = env->CallObjectMethod(callbacks_, methods_.reserve, static_cast<jint>(ordinal_),
      uri, sha, static_cast<jlong>(draft.content().size));
  check(env);
  return snapshot(env, result);
}

NativeMultipartState JniNativeMultipartJournal::load(uint32_t ordinal) {
  requireOrdinal(ordinal);
  Call call(vm_);
  auto* env = call.env();
  auto result = env->CallObjectMethod(callbacks_, methods_.load, static_cast<jint>(ordinal_));
  check(env);
  return snapshot(env, result);
}

void JniNativeMultipartJournal::simple(jmethodID operation) {
  Call call(vm_);
  auto* env = call.env();
  env->CallVoidMethod(callbacks_, operation, static_cast<jint>(ordinal_));
  check(env);
}

void JniNativeMultipartJournal::beginInitiation() { simple(methods_.beginInitiation); }

void JniNativeMultipartJournal::recordUpload(const NativeMultipartUploadReceipt& receipt) {
  Call call(vm_);
  auto* env = call.env();
  auto upload = bytes(env, receipt.uploadId, kMaximumReceiptBytes);
  env->CallVoidMethod(callbacks_, methods_.recordUpload, static_cast<jint>(ordinal_), upload);
  check(env);
  uploadId_ = receipt.uploadId;
}

void JniNativeMultipartJournal::beginPart(uint32_t number) {
  Call call(vm_);
  auto* env = call.env();
  env->CallVoidMethod(callbacks_, methods_.beginPart, static_cast<jint>(ordinal_), static_cast<jint>(number));
  check(env);
}

void JniNativeMultipartJournal::recordPart(const NativeMultipartPartReceipt& receipt) {
  Call call(vm_);
  auto* env = call.env();
  auto upload = bytes(env, receipt.uploadId, kMaximumReceiptBytes);
  auto etag = bytes(env, receipt.etag, kMaximumReceiptBytes);
  env->CallVoidMethod(callbacks_, methods_.recordPart, static_cast<jint>(ordinal_), upload,
      static_cast<jint>(receipt.partNumber), static_cast<jlong>(receipt.size), etag);
  check(env);
}

std::vector<NativeMultipartPartReceipt> JniNativeMultipartJournal::partsAfter(uint32_t after) {
  Call call(vm_);
  auto* env = call.env();
  auto result = static_cast<jobjectArray>(env->CallObjectMethod(callbacks_, methods_.partsAfter,
      static_cast<jint>(ordinal_), static_cast<jint>(after)));
  check(env);
  if (!result || uploadId_.empty()) throw std::runtime_error("Original multipart manifest unavailable");
  auto count = env->GetArrayLength(result);
  check(env);
  if (count < 0 || count > kMaximumPartsPage) throw std::logic_error("Native multipart part page exceeds its bound");
  std::vector<NativeMultipartPartReceipt> out;
  out.reserve(static_cast<size_t>(count));
  // PartReceipt is a final Java record. Keep its declaring class live in this
  // call's local frame only, even when a later page has a different loader.
  jclass type = nullptr;
  jmethodID number = nullptr;
  jmethodID size = nullptr;
  jmethodID etag = nullptr;
  for (jsize i = 0; i < count; ++i) {
    auto item = env->GetObjectArrayElement(result, i);
    check(env);
    if (!item) throw std::logic_error("Original multipart part receipt missing");
    if (!type) {
      type = env->GetObjectClass(item);
      check(env);
      if (!type) throw std::runtime_error("Original multipart receipt class unavailable");
      number = method(env, type, "number", "()I");
      size = method(env, type, "size", "()J");
      etag = method(env, type, "etag", "()[B");
    } else {
      const auto compatible = env->IsInstanceOf(item, type);
      check(env);
      if (!compatible) throw std::logic_error("Original multipart part receipt type changed");
    }
    out.push_back({uploadId_, readCount(env, item, number), readSize(env, item, size),
        readBytes(env, item, etag, kMaximumReceiptBytes)});
    env->DeleteLocalRef(item);
  }
  return out;
}

void JniNativeMultipartJournal::beginCompletion() { simple(methods_.beginCompletion); }

void JniNativeMultipartJournal::recordCompletion(const NativeMultipartCompletionReceipt& receipt) {
  Call call(vm_);
  auto* env = call.env();
  auto upload = bytes(env, receipt.upload.uploadId, kMaximumReceiptBytes);
  auto version = bytes(env, receipt.versionId, kMaximumReceiptBytes);
  auto etag = bytes(env, receipt.etag, kMaximumReceiptBytes);
  env->CallVoidMethod(callbacks_, methods_.recordCompletion, static_cast<jint>(ordinal_), upload, version, etag);
  check(env);
}

void JniNativeMultipartJournal::recordVerified(const NativeMultipartReadback& receipt) {
  Call call(vm_);
  auto* env = call.env();
  auto type = bytes(env, providerName(receipt.provider), 16);
  auto uri = bytes(env, receipt.target.uri, kMaximumTargetBytes);
  auto version = bytes(env, receipt.versionId, kMaximumReceiptBytes);
  auto digest = bytes(env, receipt.sha256, 32);
  env->CallVoidMethod(callbacks_, methods_.recordVerified, static_cast<jint>(ordinal_), type, uri, version,
      static_cast<jlong>(receipt.target.size), digest);
  check(env);
}

void JniNativeMultipartJournal::beginAbort() { simple(methods_.beginAbort); }

void JniNativeMultipartJournal::recordAbort(const NativeMultipartUploadReceipt& receipt) {
  Call call(vm_);
  auto* env = call.env();
  auto upload = bytes(env, receipt.uploadId, kMaximumReceiptBytes);
  env->CallVoidMethod(callbacks_, methods_.recordAbort, static_cast<jint>(ordinal_), upload);
  check(env);
}

JniNativeMultipartJournalFactory::JniNativeMultipartJournalFactory(JNIEnv* env, jobject callbacks) {
  if (!env || !callbacks || env->GetJavaVM(&vm_) != JNI_OK) {
    throw std::invalid_argument("Native multipart task requires its existing control callback");
  }
  callbacks_ = env->NewGlobalRef(callbacks);
  check(env);
  if (!callbacks_) throw std::runtime_error("Native multipart task callback could not be retained");
}

JniNativeMultipartJournalFactory::~JniNativeMultipartJournalFactory() {
  AttachedEnv attached(vm_);
  if (auto* env = attached.get()) env->DeleteGlobalRef(callbacks_);
}

std::unique_ptr<NativeMultipartJournal> JniNativeMultipartJournalFactory::create(uint32_t ordinal) const {
  Call call(vm_);
  return std::make_unique<JniNativeMultipartJournal>(call.env(), callbacks_, ordinal);
}

}  // namespace pangrova::jni
