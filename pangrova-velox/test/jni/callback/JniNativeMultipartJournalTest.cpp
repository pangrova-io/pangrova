#include "jni/callback/JniNativeMultipartJournal.h"

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>
#include <vector>

namespace pangrova::jni::test {
namespace {

// Exercise the journal through the JNI function table without starting a
// process-global JVM. A typed Java array cannot normally contain a foreign
// element, so inject one at the JNI boundary to check the guard before use.
struct ReceiptEnv final : JNIEnv {
  static ReceiptEnv& get(JNIEnv* env) { return *static_cast<ReceiptEnv*>(env); }

  ReceiptEnv() {
    functions = &calls;
    invoke.reserved0 = static_cast<JNIEnv*>(this);
    invoke.GetEnv = [](JavaVM* vm, void** env, jint) {
      *env = vm->functions->reserved0;
      return JNI_OK;
    };
    calls.GetJavaVM = [](JNIEnv* env, JavaVM** out) {
      *out = &get(env).vm;
      return JNI_OK;
    };
    calls.PushLocalFrame = [](JNIEnv* env, jint) { ++get(env).frames; return JNI_OK; };
    calls.PopLocalFrame = [](JNIEnv* env, jobject value) { --get(env).frames; return value; };
    calls.ExceptionCheck = [](JNIEnv* env) -> jboolean { return get(env).pending; };
    calls.ExceptionClear = [](JNIEnv* env) { get(env).pending = false; };
    calls.NewGlobalRef = [](JNIEnv*, jobject value) { return value; };
    calls.DeleteGlobalRef = [](JNIEnv*, jobject) {};
    calls.DeleteLocalRef = [](JNIEnv*, jobject) {};
    calls.GetObjectClass = [](JNIEnv* env, jobject value) {
      auto& self = get(env);
      if (value == &self.callback) return &self.callbackClass;
      ++self.classes;
      return &self.receiptClass;
    };
    calls.GetMethodID = [](JNIEnv* env, jclass type, const char* name, const char* signature) {
      auto& self = get(env);
      if (type == &self.receiptClass) self.methods.emplace_back(std::string(name) + signature);
      return reinterpret_cast<jmethodID>(type);
    };
    calls.NewByteArray = [](JNIEnv* env, jsize) { return &get(env).bytes; };
    calls.SetByteArrayRegion = [](JNIEnv*, jbyteArray, jsize, jsize, const jbyte*) {};
    calls.CallVoidMethodV = [](JNIEnv*, jobject, jmethodID, va_list) {};
    calls.CallObjectMethodV = [](JNIEnv* env, jobject value, jmethodID, va_list) -> jobject {
      auto& self = get(env);
      if (value != &self.callback) return &self.bytes;
      ++self.pages;
      return &self.page;
    };
    calls.GetArrayLength = [](JNIEnv* env, jarray value) {
      return value == &get(env).page ? get(env).count : 1;
    };
    calls.GetObjectArrayElement = [](JNIEnv* env, jobjectArray, jsize index) -> jobject {
      auto& self = get(env);
      return index == 1 ? self.second : &self.receipt;
    };
    calls.IsInstanceOf = [](JNIEnv* env, jobject value, jclass type) -> jboolean {
      auto& self = get(env);
      self.pending = self.failCheck;
      return type == &self.receiptClass && value == &self.receipt;
    };
    calls.CallIntMethodV = [](JNIEnv* env, jobject, jmethodID, va_list) { return ++get(env).reads; };
    calls.CallLongMethodV = [](JNIEnv*, jobject, jmethodID, va_list) -> jlong { return 123; };
    calls.GetByteArrayRegion = [](JNIEnv*, jbyteArray, jsize, jsize, jbyte* out) { *out = 'e'; };
  }

  JNINativeInterface_ calls{};
  JNIInvokeInterface_ invoke{};
  JavaVM vm{&invoke};
  _jclass callbackClass, receiptClass;
  _jobject callback, receipt;
  _jobjectArray page;
  _jbyteArray bytes;
  jobject second = &receipt;
  jsize count = 8;
  int classes = 0, pages = 0, reads = 0, frames = 0;
  bool pending = false, failCheck = false;
  std::vector<std::string> methods;
};

class JniNativeMultipartJournalTest : public ::testing::Test {
 protected:
  void SetUp() override { journal.recordUpload({{"s3://bucket/key", 984}, "original"}); }
  void TearDown() override {
    EXPECT_EQ(env.frames, 0);
    EXPECT_FALSE(env.pending);
  }
  ReceiptEnv env;
  JniNativeMultipartJournal journal{&env, &env.callback, 0};
};

TEST_F(JniNativeMultipartJournalTest, ResolvesAccessorsOnceForEachNonemptyPage) {
  auto page = journal.partsAfter(0);
  ASSERT_EQ(page.size(), 8u);
  EXPECT_EQ(env.pages, 1);
  EXPECT_EQ(env.classes, 1);
  EXPECT_EQ(env.methods, (std::vector<std::string>{"number()I", "size()J", "etag()[B"}));
  for (size_t i = 0; i < page.size(); ++i) {
    EXPECT_EQ(page[i].partNumber, i + 1);
    EXPECT_EQ(page[i].uploadId, "original");
    EXPECT_EQ(page[i].size, 123u);
    EXPECT_EQ(page[i].etag, "e");
  }
  env.count = 1;
  EXPECT_EQ(journal.partsAfter(8).size(), 1u);
  EXPECT_EQ(env.classes, 2);
  EXPECT_EQ(env.methods.size(), 6u);
  EXPECT_EQ(env.pages, 2);
}

TEST_F(JniNativeMultipartJournalTest, EmptyOrOversizedPageHasNoAccessors) {
  env.count = 0;
  EXPECT_TRUE(journal.partsAfter(0).empty());
  env.count = 9;
  EXPECT_THROW(journal.partsAfter(0), std::logic_error);
  EXPECT_EQ(env.pages, 2);
  EXPECT_EQ(env.classes, 0);
  EXPECT_TRUE(env.methods.empty());
}

TEST_F(JniNativeMultipartJournalTest, NeverInvokesAccessorsOnMissingOrForeignElement) {
  env.second = nullptr;
  EXPECT_THROW(journal.partsAfter(0), std::logic_error);
  EXPECT_EQ(env.reads, 1);
  env.second = &env.callback;
  EXPECT_THROW(journal.partsAfter(0), std::logic_error);
  EXPECT_EQ(env.reads, 2);
  EXPECT_EQ(env.pages, 2);
}

TEST_F(JniNativeMultipartJournalTest, RejectsExceptionDuringTypeCheckBeforeAccess) {
  env.failCheck = true;
  EXPECT_THROW(journal.partsAfter(0), std::runtime_error);
  EXPECT_EQ(env.reads, 1);
  EXPECT_EQ(env.pages, 1);
}

}  // namespace
}  // namespace pangrova::jni::test
