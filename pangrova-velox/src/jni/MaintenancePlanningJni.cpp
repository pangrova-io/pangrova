#include <jni.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "jni/JniEntryPoints.h"
#include "jni/LanceRecordedBTreeEvidence.h"
#include "engine/resource/OrdinaryMaintenancePlanner.h"

namespace pangrova::jni {
namespace {
using Planner = resource::OrdinaryMaintenancePlanner;

void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original Native maintenance planning request");
}
std::string bytes(JNIEnv* env, jbyteArray value, size_t limit) {
  require(value != nullptr);
  const auto count = env->GetArrayLength(value);
  require(count > 0 && static_cast<size_t>(count) <= limit);
  std::string result(static_cast<size_t>(count), '\0');
  env->GetByteArrayRegion(value, 0, count, reinterpret_cast<jbyte*>(result.data()));
  require(!env->ExceptionCheck());
  return result;
}
std::string hex(const uint8_t* digest) {
  static constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(64);
  for (size_t i = 0; i < 32; ++i) {
    result.push_back(digits[digest[i] >> 4]);
    result.push_back(digits[digest[i] & 15]);
  }
  return result;
}
Planner& owner(jlong handle) {
  require(handle != 0);
  return *reinterpret_cast<Planner*>(static_cast<intptr_t>(handle));
}
void fail(JNIEnv* env, const std::exception& error) {
  if (!env->ExceptionCheck()) throwJniCallException(env, error.what());
}
}  // namespace
}  // namespace pangrova::jni

extern "C" {
JNIEXPORT jlong JNICALL
Java_org_pangrova_worker_catalog_CatalogLanceNativePlanner_nativeOpen0(
    JNIEnv* env, jclass, jbyteArray accepted, jobjectArray receipts, jbyteArray complete,
    jbyteArray storage, jlongArray profile, jlong deadline, jlong readBytes, jbyteArray recordedBTree) {
  using namespace pangrova::jni;
  try {
    constexpr size_t limit = 2 * 1024 * 1024;
    require(deadline > 0 && readBytes > 0 && receipts && profile && env->GetArrayLength(profile) == 14);
    auto originalStorage = bytes(env, storage, limit);
    std::array<jlong, 14> options{};
    env->GetLongArrayRegion(profile, 0, static_cast<jsize>(options.size()), options.data());
    require(!env->ExceptionCheck());
    for (size_t i = 0; i < options.size(); ++i) require(options[i] >= 0);
    require(static_cast<uint64_t>(options.back()) <= std::numeric_limits<uint32_t>::max());
    auto number = [&](size_t i) { return static_cast<uint64_t>(options.at(i)); };
    const pangrova::resource::OrdinaryMaintenancePlanningOptions nativeProfile{number(0), number(1), number(2), number(3),
        number(4), number(5), number(6), number(7), number(8), number(9), number(10), number(11), number(12),
        static_cast<uint32_t>(options.back())};
    const auto count = env->GetArrayLength(receipts);
    require(count >= 2 && count <= 257);
    std::vector<std::string> members;
    members.reserve(static_cast<size_t>(count));
    size_t total = 0;
    for (jsize i = 0; i < count; ++i) {
      auto value = static_cast<jbyteArray>(env->GetObjectArrayElement(receipts, i));
      auto wire = bytes(env, value, limit);
      env->DeleteLocalRef(value);
      require(total <= limit - wire.size());
      total += wire.size();
      members.push_back(std::move(wire));
    }
    auto btree = readRecordedIndexRoster(env, recordedBTree);
    auto scope = pangrova::resource::openLanceOrdinaryMaintenancePlanner(bytes(env, accepted, limit), std::move(members),
        bytes(env, complete, 32), std::move(originalStorage), nativeProfile, static_cast<uint64_t>(deadline),
        static_cast<uint64_t>(readBytes), btree);
    return static_cast<jlong>(reinterpret_cast<intptr_t>(scope.release()));
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native planning open failed"); }
  return 0;
}

JNIEXPORT jobject JNICALL
Java_org_pangrova_worker_catalog_CatalogLanceNativePlanner_nativePlan0(
    JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try {
    auto& scope = owner(handle);
    scope.prepare();
    const auto summary = scope.summary();
    JniLocalFrameGuard frame(env, 12);
    require(frame.valid());
    auto factType = env->FindClass("org/pangrova/protocol/catalog/LanceOrdinaryPlanResult$GroupFact");
    auto resultType = env->FindClass("org/pangrova/protocol/catalog/LanceOrdinaryPlanResult");
    require(factType && resultType && !env->ExceptionCheck());
    auto factCtor = env->GetMethodID(factType, "<init>", "(JLjava/lang/String;Ljava/lang/String;IJJ)V");
    auto nativeResult = env->GetStaticMethodID(resultType, "nativeResult",
        "(Ljava/lang/String;[Lorg/pangrova/protocol/catalog/LanceOrdinaryPlanResult$GroupFact;[B)"
        "Lorg/pangrova/protocol/catalog/LanceOrdinaryPlanResult;");
    require(factCtor && nativeResult && !env->ExceptionCheck());
    auto groups = env->NewObjectArray(static_cast<jsize>(summary.groups), factType, nullptr);
    require(groups && !env->ExceptionCheck());
    const auto plan = hex(summary.plan_sha256.data());
    for (size_t i = 0; i < summary.groups; ++i) {
      const auto fact = scope.group(i);
      require(hex(fact.plan_sha256.data()) == plan && fact.input_files <= static_cast<uint64_t>(std::numeric_limits<jint>::max()) &&
          fact.input_bytes <= static_cast<uint64_t>(std::numeric_limits<jlong>::max()) && fact.physical_rows <= static_cast<uint64_t>(std::numeric_limits<jlong>::max()));
      JniLocalFrameGuard memberFrame(env, 5);
      require(memberFrame.valid());
      auto task = env->NewStringUTF(hex(fact.sdk_task_sha256.data()).c_str());
      auto inventory = env->NewStringUTF(hex(fact.input_inventory_sha256.data()).c_str());
      require(task && inventory && !env->ExceptionCheck());
      auto item = env->NewObject(factType, factCtor, static_cast<jlong>(fact.ordinal), task, inventory,
          static_cast<jint>(fact.input_files), static_cast<jlong>(fact.input_bytes), static_cast<jlong>(fact.physical_rows));
      require(item && !env->ExceptionCheck());
      env->SetObjectArrayElement(groups, static_cast<jsize>(i), item);
      require(!env->ExceptionCheck());
    }
    auto fingerprint = env->NewStringUTF(plan.c_str());
    require(fingerprint && !env->ExceptionCheck());
    std::array<uint8_t, 54> wire{};
    wire[0] = 1;
    wire[1] = summary.btree ? 1 : 0;
    if (summary.btree) {
      const auto& source = *summary.btree;
      std::copy(source.contributor.begin(), source.contributor.end(), wire.begin() + 2);
      const auto field = static_cast<uint32_t>(source.field_id);
      for (size_t i = 0; i < 4; ++i) wire[18 + i] = static_cast<uint8_t>(field >> (8 * (3 - i)));
      std::copy(source.membership_sha256.begin(), source.membership_sha256.end(), wire.begin() + 22);
    }
    const jsize size = summary.btree ? static_cast<jsize>(wire.size()) : 2;
    auto evidence = env->NewByteArray(size);
    require(evidence && !env->ExceptionCheck());
    env->SetByteArrayRegion(evidence, 0, size, reinterpret_cast<const jbyte*>(wire.data()));
    require(!env->ExceptionCheck());
    auto result = env->CallStaticObjectMethod(resultType, nativeResult, fingerprint, groups, evidence);
    require(result && !env->ExceptionCheck());
    return frame.popWithResult(result);
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native SDK planning failed"); }
  return nullptr;
}

JNIEXPORT void JNICALL
Java_org_pangrova_worker_catalog_CatalogLanceNativePlanner_nativeCancel0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try { owner(handle).cancel(); } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native planning cancel failed"); }
}
JNIEXPORT void JNICALL
Java_org_pangrova_worker_catalog_CatalogLanceNativePlanner_nativeClose0(JNIEnv* env, jclass, jlong handle) {
  using namespace pangrova::jni;
  try {
    auto& scope = owner(handle);
    scope.close();
    delete &scope;
  } catch (const std::exception& error) { fail(env, error); }
  catch (...) { if (!env->ExceptionCheck()) throwJniCallException(env, "Original Native planning close failed"); }
}
}  // extern "C"
