#include <jni.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "engine/resource/OrdinaryMaintenanceFinalization.h"
#include "jni/JniEntryPoints.h"
#include "jni/LanceRecordedBTreeEvidence.h"

namespace pangrova::jni {
namespace {
using Finalization = resource::OrdinaryMaintenanceFinalization;
constexpr size_t kWireLimit = 2 * 1024 * 1024;
constexpr size_t kFrozenChunkBytes = 64 * 1024;

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original Native finalization request");
}

std::string bytes(JNIEnv* env, jbyteArray value, size_t max) {
  require(value);
  const auto size = env->GetArrayLength(value);
  require(size > 0 && static_cast<size_t>(size) <= max);
  std::string data(static_cast<size_t>(size), '\0');
  env->GetByteArrayRegion(value, 0, size, reinterpret_cast<jbyte*>(data.data()));
  require(!env->ExceptionCheck());
  return data;
}

template <size_t N>
std::array<uint8_t, N> fixed(JNIEnv* env, jbyteArray value) {
  require(value && env->GetArrayLength(value) == static_cast<jsize>(N));
  std::array<uint8_t, N> data{};
  env->GetByteArrayRegion(value, 0, static_cast<jsize>(N), reinterpret_cast<jbyte*>(data.data()));
  require(!env->ExceptionCheck());
  return data;
}

std::vector<std::string> receipts(JNIEnv* env, jobjectArray values, jsize max) {
  require(values);
  const auto count = env->GetArrayLength(values);
  require(count >= 2 && count <= max);
  std::vector<std::string> output;
  output.reserve(static_cast<size_t>(count));
  size_t remaining = kWireLimit;
  for (jsize i = 0; i < count; ++i) {
    JniLocalFrameGuard frame(env, 2);
    require(frame.valid());
    auto object = static_cast<jbyteArray>(env->GetObjectArrayElement(values, i));
    require(!env->ExceptionCheck());
    auto data = bytes(env, object, remaining);
    remaining -= data.size();
    output.push_back(std::move(data));
  }
  return output;
}

template <typename T>
T checked(uint64_t value) {
  require(value <= static_cast<uint64_t>(std::numeric_limits<T>::max()));
  return static_cast<T>(value);
}

Finalization& owner(jlong handle) {
  require(handle != 0);
  return *reinterpret_cast<Finalization*>(static_cast<intptr_t>(handle));
}

resource::OrdinaryMaintenancePlanningOptions profile(JNIEnv* env, jlongArray input) {
  constexpr jsize size = 14;
  require(input && env->GetArrayLength(input) == size);
  std::array<jlong, size> options{};
  env->GetLongArrayRegion(input, 0, size, options.data());
  require(!env->ExceptionCheck());
  for (auto value : options) require(value >= 0);
  auto at = [&](size_t index) { return static_cast<uint64_t>(options.at(index)); };
  return {at(0), at(1), at(2), at(3), at(4), at(5), at(6), at(7), at(8), at(9), at(10), at(11), at(12),
      checked<uint32_t>(at(13))};
}

Finalization::Intent publication(JNIEnv* env, jbyteArray intent, jbyteArray transaction, jlong timestamp) {
  require(timestamp > 0);
  return {fixed<32>(env, intent), fixed<16>(env, transaction), static_cast<uint64_t>(timestamp)};
}

template <size_t N>
jbyteArray binary(JNIEnv* env, const std::array<uint8_t, N>& data) {
  const auto size = static_cast<jsize>(N);
  auto output = env->NewByteArray(size);
  require(output && !env->ExceptionCheck());
  env->SetByteArrayRegion(output, 0, size, reinterpret_cast<const jbyte*>(data.data()));
  require(!env->ExceptionCheck());
  return output;
}

jobjectArray members(JNIEnv* env, jclass type, jmethodID ctor, const std::vector<Finalization::Member>& data) {
  auto result = env->NewObjectArray(checked<jsize>(data.size()), type, nullptr);
  require(result && !env->ExceptionCheck());
  for (size_t index = 0; index < data.size(); ++index) {
    JniLocalFrameGuard frame(env, 4);
    require(frame.valid());
    auto path = env->NewStringUTF(data[index].path.c_str());
    require(path && !env->ExceptionCheck());
    auto member = env->NewObject(type, ctor, path, checked<jlong>(data[index].bytes));
    require(member && !env->ExceptionCheck());
    env->SetObjectArrayElement(result, checked<jsize>(index), member);
    require(!env->ExceptionCheck());
  }
  return result;
}

template <typename Operation>
decltype(auto) invoke(JNIEnv* env, Operation body) {
  using Result = decltype(body());
  try {
    return body();
  } catch (const std::exception& failure) {
    if (!env->ExceptionCheck()) throwJniCallException(env, failure.what());
  } catch (...) {
    if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native Lance finalization JNI failed");
  }
  if constexpr (!std::is_void_v<Result>) {
    return Result{};
  }
}

}  // namespace
}  // namespace pangrova::jni

extern "C" {
JNIEXPORT jlong JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_open(
    JNIEnv* env, jclass, jbyteArray accepted, jobjectArray retained, jbyteArray complete, jbyteArray storage,
    jlongArray options, jlong deadline, jlong readBytes, jboolean observe, jbyteArray recordedBTree) {
  using namespace pangrova::jni;
  return invoke(env, [&] {
    require(deadline > 0 && readBytes > 0);
    auto input = bytes(env, accepted, kWireLimit);
    auto original = receipts(env, retained, 257);
    auto digest = bytes(env, complete, 32);
    require(digest.size() == 32);
    auto binding = bytes(env, storage, kWireLimit);
    auto scope = pangrova::resource::openLanceOrdinaryMaintenanceFinalization(std::move(input),
        std::move(original), std::move(digest), std::move(binding), profile(env, options),
        static_cast<uint64_t>(deadline), static_cast<uint64_t>(readBytes),
        observe ? Finalization::Role::Observer : Finalization::Role::Producer, readRecordedIndexRoster(env, recordedBTree));
    return static_cast<jlong>(reinterpret_cast<intptr_t>(scope.release()));
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_begin(
    JNIEnv* env, jclass, jlong handle, jbyteArray plan) {
  using namespace pangrova::jni;
  invoke(env, [&] { owner(handle).begin(fixed<32>(env, plan)); });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_reopen(
    JNIEnv* env, jclass, jlong handle, jbyteArray plan, jbyteArray task, jbyteArray inventory, jlong ordinal,
    jlong inputFiles, jlong inputBytes, jlong rows, jbyteArray attempt, jobjectArray retained, jint outputFiles,
    jlong outputBytes) {
  using namespace pangrova::jni;
  invoke(env, [&] {
    require(ordinal >= 0 && inputFiles > 0 && inputBytes > 0 && rows > 0 && outputFiles >= 2 && outputBytes > 0);
    const pangrova::resource::OrdinaryMaintenancePlanner::Group issued{fixed<32>(env, plan),
        fixed<32>(env, task), fixed<32>(env, inventory), static_cast<uint64_t>(ordinal),
        static_cast<uint64_t>(inputFiles), static_cast<uint64_t>(inputBytes), static_cast<uint64_t>(rows)};
    auto original = receipts(env, retained, 256);
    owner(handle).reopenSettledStage(issued, fixed<16>(env, attempt), original,
        static_cast<size_t>(outputFiles), static_cast<uint64_t>(outputBytes));
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_freeze(
    JNIEnv* env, jclass, jlong handle, jbyteArray intent, jbyteArray transaction, jlong timestamp) {
  using namespace pangrova::jni;
  invoke(env, [&] { owner(handle).freeze(publication(env, intent, transaction, timestamp)); });
}

JNIEXPORT jobject JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_freezeIndexed(
    JNIEnv* env, jclass, jlong handle, jbyteArray intent, jbyteArray transaction, jlong timestamp,
    jbyteArray spillRoot, jint outputFiles, jlong outputBytes) {
  using namespace pangrova::jni;
  return invoke(env, [&] {
    constexpr jint kIndexedFiles = 64;
    require(outputFiles > 0 && outputFiles <= kIndexedFiles && outputBytes > 0);
    const auto spill = bytes(env, spillRoot, 8192);
    require(spill.find('\0') == std::string::npos);
    const auto inventory = owner(handle).freezeIndexed(publication(env, intent, transaction, timestamp), spill,
        static_cast<size_t>(outputFiles), static_cast<uint64_t>(outputBytes));
    JniLocalFrameGuard frame(env, 8);
    require(frame.valid());
    auto type = env->FindClass("org/pangrova/worker/catalog/LanceFinalizationNativeCalls$IndexedInventory");
    require(type && !env->ExceptionCheck());
    auto ctor = env->GetMethodID(type, "<init>", "([BII)V");
    require(ctor && !env->ExceptionCheck());
    auto result = env->NewObject(type, ctor, binary(env, inventory.successor), static_cast<jint>(inventory.field_id),
        checked<jint>(inventory.files));
    require(result && !env->ExceptionCheck());
    return frame.popWithResult(result);
  });
}

JNIEXPORT jobject JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_output(
    JNIEnv* env, jclass, jlong handle, jint index) {
  using namespace pangrova::jni;
  return invoke(env, [&] {
    require(index >= 0 && index < 66);
    const auto output = owner(handle).frozenOutput(static_cast<size_t>(index));
    JniLocalFrameGuard frame(env, 8);
    require(frame.valid());
    auto type = env->FindClass("org/pangrova/worker/catalog/LanceFinalizationNativeCalls$FrozenOutput");
    require(type && !env->ExceptionCheck());
    auto ctor = env->GetMethodID(type, "<init>", "(Ljava/lang/String;J[B)V");
    require(ctor && !env->ExceptionCheck());
    auto path = env->NewStringUTF(output.object.path.c_str());
    require(path && !env->ExceptionCheck());
    auto result = env->NewObject(type, ctor, path, checked<jlong>(output.object.bytes), binary(env, output.sha256));
    require(result && !env->ExceptionCheck());
    return frame.popWithResult(result);
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_read(
    JNIEnv* env, jclass, jlong handle, jint index, jlong offset, jbyteArray range) {
  using namespace pangrova::jni;
  invoke(env, [&] {
    require(index >= 0 && index < 66 && offset >= 0 && range);
    const auto count = env->GetArrayLength(range);
    require(count > 0 && static_cast<size_t>(count) <= kFrozenChunkBytes);
    std::vector<uint8_t> data(static_cast<size_t>(count));
    owner(handle).readFrozen(static_cast<size_t>(index), static_cast<uint64_t>(offset), data);
    env->SetByteArrayRegion(range, 0, count, reinterpret_cast<const jbyte*>(data.data()));
    require(!env->ExceptionCheck());
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_bindRecoveredReadExtents(
    JNIEnv* env, jclass, jlong handle, jlongArray values) {
  using namespace pangrova::jni;
  invoke(env, [&] {
    require(values);
    const auto count = env->GetArrayLength(values);
    require(count >= 3 && count <= 66);
    std::array<jlong, 66> input{};
    env->GetLongArrayRegion(values, 0, count, input.data());
    require(!env->ExceptionCheck());
    std::vector<uint64_t> result;
    result.reserve(static_cast<size_t>(count));
    for (jsize index = 0; index < count; ++index) {
      require(input[index] > 0);
      result.push_back(static_cast<uint64_t>(input[index]));
    }
    owner(handle).bindRecoveredReadExtents(result);
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_beginProviderRead(
    JNIEnv* env, jclass, jlong handle, jlong bytes) {
  using namespace pangrova::jni;
  invoke(env, [&] {
    require(bytes > 0);
    owner(handle).beginExternalRead(static_cast<uint64_t>(bytes));
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_finishProviderRead(
    JNIEnv* env, jclass, jlong handle, jlong bytes) {
  using namespace pangrova::jni;
  invoke(env, [&] {
    require(bytes > 0);
    owner(handle).finishExternalRead(static_cast<uint64_t>(bytes));
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_abortProviderRead(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  invoke(env, [&] { owner(handle).abortExternalRead(); });
}

JNIEXPORT jobject JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_observe(
    JNIEnv* env, jclass, jlong handle, jbyteArray intent, jbyteArray transaction, jlong timestamp,
    jobjectArray finalObjects, jint retainedLimit, jint generatedCount) {
  using namespace pangrova::jni;
  return invoke(env, [&] {
    require(retainedLimit >= 0 && generatedCount > 0);
    constexpr int maxFinalObservationObjects = 66;
    auto metadata = receipts(env, finalObjects, maxFinalObservationObjects);
    auto observed = owner(handle).observe(publication(env, intent, transaction, timestamp), metadata,
        static_cast<size_t>(retainedLimit), static_cast<size_t>(generatedCount));
    JniLocalFrameGuard frame(env, 24);
    require(frame.valid());
    auto member = env->FindClass("org/pangrova/worker/catalog/LanceFinalizationNativeCalls$Member");
    require(member && !env->ExceptionCheck());
    auto observation = env->FindClass("org/pangrova/worker/catalog/LanceFinalizationNativeCalls$Observation");
    require(observation && !env->ExceptionCheck());
    auto memberCtor = env->GetMethodID(member, "<init>", "(Ljava/lang/String;J)V");
    require(memberCtor && !env->ExceptionCheck());
    auto ctor = env->GetMethodID(observation, "<init>",
        "(JJ[B[B[B[B[Lorg/pangrova/worker/catalog/LanceFinalizationNativeCalls$Member;"
        "[Lorg/pangrova/worker/catalog/LanceFinalizationNativeCalls$Member;)V");
    require(ctor && !env->ExceptionCheck());
    auto kept = members(env, member, memberCtor, observed.retained);
    auto added = members(env, member, memberCtor, observed.generated);
    auto parent = binary(env, observed.original_manifest);
    auto schema = binary(env, observed.schema);
    auto manifest = binary(env, observed.manifest);
    auto txn = binary(env, observed.transaction);
    auto result = env->NewObject(observation, ctor, checked<jlong>(observed.version), checked<jlong>(observed.rows),
        parent, schema, manifest, txn, kept, added);
    require(result && !env->ExceptionCheck());
    return frame.popWithResult(result);
  });
}

JNIEXPORT void JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_cancel(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  invoke(env, [&] { owner(handle).cancel(); });
}

JNIEXPORT jlongArray JNICALL Java_org_pangrova_worker_catalog_LanceFinalizationNativeCalls_close(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  return invoke(env, [&] {
    // Allocate the Java result first; the original handle stays valid on any failure.
    auto result = env->NewLongArray(5);
    require(result && !env->ExceptionCheck());
    auto& scope = owner(handle);
    const auto reads = scope.close();
    const std::array<jlong, 5> counters{checked<jlong>(reads.requested_bytes), checked<jlong>(reads.returned_bytes),
        checked<jlong>(reads.payload_calls), checked<jlong>(reads.metadata_calls), checked<jlong>(reads.failed_calls)};
    env->SetLongArrayRegion(result, 0, 5, counters.data());
    require(!env->ExceptionCheck());
    delete &scope;
    return result;
  });
}
}  // extern "C"
