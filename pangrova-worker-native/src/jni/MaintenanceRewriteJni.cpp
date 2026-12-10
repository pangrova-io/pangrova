#include <jni.h>

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "jni/JniEntryPoints.h"
#include "lance/LanceOrdinaryRewriteOwner.h"

namespace pangrova::jni {
namespace {
using Owner = lance::LanceOrdinaryRewriteOwner;

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original Native ordinary maintenance request");
}
std::string bytes(JNIEnv* env, jbyteArray value, size_t limit) {
  require(value != nullptr);
  const auto size = env->GetArrayLength(value);
  require(size > 0 && static_cast<size_t>(size) <= limit);
  std::string result(static_cast<size_t>(size), '\0');
  env->GetByteArrayRegion(value, 0, size, reinterpret_cast<jbyte*>(result.data()));
  require(!env->ExceptionCheck());
  return result;
}
Owner& owner(jlong value) {
  require(value != 0);
  return *reinterpret_cast<Owner*>(static_cast<intptr_t>(value));
}
void fail(JNIEnv* env, const std::exception& error) {
  if (!env->ExceptionCheck()) throwJniCallException(env, error.what());
}
}  // namespace
}  // namespace pangrova::jni

extern "C" {
JNIEXPORT jlong JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeOpen0(
    JNIEnv* env, jclass, jbyteArray original, jbyteArray accepted, jobjectArray receipts,
    jbyteArray complete, jbyteArray storage, jbyteArray spill) {
  using namespace pangrova::jni;
  try {
    constexpr size_t metadataLimit = 2 * 1024 * 1024;
    Owner::Request request;
    Owner::Storage originalStorage;
    require(request.ParseFromString(bytes(env, original, metadataLimit)) &&
        originalStorage.ParseFromString(bytes(env, storage, metadataLimit)) && receipts != nullptr);
    const auto count = env->GetArrayLength(receipts);
    require(count >= 2 && count <= 257);
    std::vector<std::string> members;
    members.reserve(static_cast<size_t>(count));
    size_t total = 0;
    for (jsize i = 0; i < count; ++i) {
      auto value = static_cast<jbyteArray>(env->GetObjectArrayElement(receipts, i));
      auto wire = bytes(env, value, metadataLimit);
      env->DeleteLocalRef(value);
      require(total <= metadataLimit - wire.size());
      total += wire.size();
      members.push_back(std::move(wire));
    }
    auto scope = std::make_unique<Owner>(std::move(request), bytes(env, accepted, metadataLimit),
        std::move(members), bytes(env, complete, 32), std::move(originalStorage), bytes(env, spill, 8192));
    return static_cast<jlong>(reinterpret_cast<intptr_t>(scope.release()));
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite open failed"); }
  return 0;
}

JNIEXPORT void JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativePrepare0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try { owner(handle).prepare(); } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite prepare failed"); }
}
JNIEXPORT jint JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeCount0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try { return static_cast<jint>(owner(handle).outputCount()); }
  catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite count failed"); }
  return 0;
}
JNIEXPORT jobject JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeMember0(
    JNIEnv* env, jclass, jlong handle, jint index) {
  using namespace pangrova::jni;
  try {
    require(index >= 0);
    auto item = owner(handle).output(static_cast<size_t>(index));
    const std::string path(reinterpret_cast<const char*>(item.path), item.path_len);
    const auto sha = Owner::hex(std::string_view(reinterpret_cast<const char*>(item.sha256), sizeof(item.sha256)));
    JniLocalFrameGuard frame(env, 6);
    require(frame.valid());
    auto type = env->FindClass("org/pangrova/worker/maintenance/WorkerLanceRewriteTransfer$Member");
    require(type != nullptr && !env->ExceptionCheck());
    auto constructor = env->GetMethodID(type, "<init>", "(Ljava/lang/String;JLjava/lang/String;)V");
    require(constructor != nullptr && !env->ExceptionCheck());
    auto relative = env->NewStringUTF(path.c_str());
    auto digest = env->NewStringUTF(sha.c_str());
    require(relative && digest && !env->ExceptionCheck());
    auto result = env->NewObject(type, constructor, relative, static_cast<jlong>(item.bytes), digest);
    require(result && !env->ExceptionCheck());
    return frame.popWithResult(result);
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite member failed"); }
  return nullptr;
}
JNIEXPORT void JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeRead0(
    JNIEnv* env, jclass, jlong handle, jint index, jlong offset, jbyteArray destination, jint count) {
  using namespace pangrova::jni;
  try {
    require(index >= 0 && offset >= 0 && count > 0 && count <= PANGROVA_LANCE_ORDINARY_REWRITE_CHUNK_BYTES &&
        destination && count <= env->GetArrayLength(destination));
    std::vector<uint8_t> buffer(static_cast<size_t>(count));
    owner(handle).read(static_cast<size_t>(index), static_cast<uint64_t>(offset), buffer);
    env->SetByteArrayRegion(destination, 0, count, reinterpret_cast<const jbyte*>(buffer.data()));
    require(!env->ExceptionCheck());
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite read failed"); }
}
JNIEXPORT void JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeCancel0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try { owner(handle).cancel(); } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite cancel failed"); }
}
JNIEXPORT void JNICALL
Java_org_pangrova_worker_maintenance_WorkerLanceRewriteResources_nativeClose0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try {
    auto& scope = owner(handle);
    scope.close();
    delete &scope;
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native rewrite close failed"); }
}
}  // extern "C"
