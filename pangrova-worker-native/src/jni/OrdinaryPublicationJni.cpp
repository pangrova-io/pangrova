#include "jni/JniEntryPoints.h"
#include "engine/resource/OrdinaryInitialCandidate.h"

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
void require(bool valid) {
  if (!valid) throw std::invalid_argument("Invalid original ordinary candidate JNI input");
}
void check(JNIEnv* env) { require(env && !env->ExceptionCheck()); }

std::string incoming(JNIEnv* env, jbyteArray value, size_t limit) {
  require(value != nullptr);
  const auto length = env->GetArrayLength(value);
  check(env);
  require(length > 0 && static_cast<size_t>(length) <= limit);
  std::string bytes(static_cast<size_t>(length), '\0');
  env->GetByteArrayRegion(value, 0, length, reinterpret_cast<jbyte*>(bytes.data()));
  check(env);
  return bytes;
}
std::string element(JNIEnv* env, jobjectArray values, jsize index, size_t limit) {
  pangrova::jni::JniLocalFrameGuard frame(env, 2);
  require(frame.valid());
  auto value = static_cast<jbyteArray>(env->GetObjectArrayElement(values, index));
  check(env);
  return incoming(env, value, limit);
}
jbyteArray outgoing(JNIEnv* env, const std::string& bytes) {
  require(!bytes.empty() && bytes.size() <= 8 * 1024 * 1024);
  const auto result = env->NewByteArray(static_cast<jsize>(bytes.size()));
  check(env);
  require(result != nullptr);
  env->SetByteArrayRegion(result, 0, static_cast<jsize>(bytes.size()),
      reinterpret_cast<const jbyte*>(bytes.data()));
  check(env);
  return result;
}
}  // namespace

extern "C" JNIEXPORT jobjectArray JNICALL
Java_org_pangrova_worker_jni_NativeRuntime_nativePrepareOrdinaryInitialCandidate0(
    JNIEnv* env, jclass, jbyteArray request, jbyteArray storage, jobjectArray data,
    jobjectArray transaction, jobjectArray attempts, jlongArray rows, jlong timestampMs, jlong expectedTotalRows) {
  try {
    require(env && request && storage && data && transaction && attempts && rows && timestampMs > 0 && expectedTotalRows >= 0);
    pangrova::jni::JniLocalFrameGuard frame(env, 8);
    require(frame.valid());
    const auto count = env->GetArrayLength(data);
    require(count > 0 && count <= 256 && env->GetArrayLength(transaction) == count &&
        env->GetArrayLength(attempts) == count && env->GetArrayLength(rows) == count);
    check(env);
    std::vector<jlong> rowCounts(static_cast<size_t>(count));
    env->GetLongArrayRegion(rows, 0, count, rowCounts.data());
    check(env);
    std::vector<pangrova::resource::OrdinaryInitialInput> inputs;
    inputs.reserve(static_cast<size_t>(count));
    size_t totalBytes = 0;
    size_t totalFiles = 0;
    for (jsize index = 0; index < count; ++index) {
      auto rowCount = rowCounts.at(static_cast<size_t>(index));
      require(rowCount >= 0);
      // The original request and receipt metadata remain bounded even over
      // many winning files. The data payload is never carried through JNI.
      pangrova::jni::JniLocalFrameGuard winnerFrame(env, 3);
      require(winnerFrame.valid());
      auto originals = static_cast<jobjectArray>(env->GetObjectArrayElement(data, index));
      check(env);
      require(originals != nullptr);
      const auto files = env->GetArrayLength(originals);
      check(env);
      require(files >= 0 && files <= 256 && ((files == 0) == (rowCount == 0)));
      totalFiles += static_cast<size_t>(files);
      require(totalFiles <= 256);
      std::vector<std::string> dataBytes;
      dataBytes.reserve(static_cast<size_t>(files));
      for (jsize ordinal = 0; ordinal < files; ++ordinal) {
        auto receipt = element(env, originals, ordinal, 16 * 1024);
        totalBytes += receipt.size();
        require(totalBytes <= 2 * 1024 * 1024);
        dataBytes.push_back(std::move(receipt));
      }
      auto transactionBytes = element(env, transaction, index, 16 * 1024);
      auto attemptBytes = element(env, attempts, index, 16 * 1024);
      totalBytes += transactionBytes.size() + attemptBytes.size();
      require(totalBytes <= 2 * 1024 * 1024);
      inputs.push_back({std::move(dataBytes), std::move(transactionBytes), std::move(attemptBytes),
          static_cast<uint64_t>(rowCount)});
    }
    const auto result = pangrova::resource::prepareOrdinaryInitialCandidate(
        incoming(env, request, 2 * 1024 * 1024), incoming(env, storage, 64 * 1024),
        inputs, static_cast<uint64_t>(timestampMs), static_cast<uint64_t>(expectedTotalRows));
    auto byteArrayClass = env->FindClass("[B");
    check(env);
    require(byteArrayClass != nullptr);
    require(result.removedDataPaths.size() <= 256 &&
        (result.observedStageProjection.empty() || result.removedDataPaths.empty()));
    const auto outputCount = result.observedStageProjection.empty()
        ? 2 + static_cast<jsize>(result.removedDataPaths.size()) : 3;
    auto output = env->NewObjectArray(outputCount, byteArrayClass, nullptr);
    check(env);
    require(output != nullptr);
    env->SetObjectArrayElement(output, 0, outgoing(env, result.transaction));
    check(env);
    env->SetObjectArrayElement(output, 1, outgoing(env, result.manifest));
    check(env);
    if (!result.observedStageProjection.empty()) {
      require(result.observedStageProjection.size() == 32);
      env->SetObjectArrayElement(output, 2, outgoing(env, result.observedStageProjection));
      check(env);
    }
    jsize index = 2;
    for (const auto& path : result.removedDataPaths) {
      auto bytes = outgoing(env, path);
      env->SetObjectArrayElement(output, index++, bytes);
      check(env);
      env->DeleteLocalRef(bytes);
    }
    return static_cast<jobjectArray>(frame.popWithResult(output));
  } catch (const std::exception& error) {
    if (!env->ExceptionCheck()) pangrova::jni::throwJniCallException(env, error.what());
  } catch (...) {
    if (!env->ExceptionCheck()) pangrova::jni::throwJniCallException(env, "Original ordinary SDK preparation failed");
  }
  return nullptr;
}
