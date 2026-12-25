#include <jni.h>
#include <gflags/gflags.h>
#include <cblas.h>
#include <cstdint>
#include <string>

#if defined(__x86_64__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_acle.h>
#include <arm_neon.h>
#else
#error Unsupported qualification architecture
#endif

DEFINE_int32(portable_sdk_probe_marker, 0, "Portable SDK GFlags ABI probe");
extern "C" int32_t pangrova_rust_probe(int32_t);

static __attribute__((noinline)) bool test_isa(int32_t value) {
#if defined(__x86_64__)
    __m256i lanes = _mm256_set1_epi32(value);
    __asm__ volatile("" : "+x"(lanes)); // Retain the actual vector instruction.
    const __m256i doubled = _mm256_add_epi32(lanes, lanes);
    return _mm256_extract_epi32(doubled, 3) == value * 2;
#else
    const uint32_t input = static_cast<uint32_t>(value);
    uint32_t software = input;
    for (unsigned bit = 0; bit < 32; ++bit) {
        software = (software >> 1) ^ ((software & 1u) ? 0x82f63b78u : 0u);
    }
    uint8x16_t zero = vdupq_n_u8(0);
    __asm__ volatile("" : "+w"(zero));
    const uint8x16_t aes = vaeseq_u8(zero, zero);
    return __crc32cw(0, input) == software && vgetq_lane_u8(aes, 0) == 0x63;
#endif
}

extern "C" JNIEXPORT jint JNICALL Java_Probe_verify(JNIEnv*, jclass, jint value) {
    if (value != 13 || !test_isa(value)) return -1;
    GFLAGS_NAMESPACE::SetCommandLineOption("portable_sdk_probe_marker", std::to_string(value).c_str());
    const double x[] = {1, 2};
    const double y[] = {3, 4};
    const double dot = cblas_ddot(2, x, 1, y, 1);
    if (dot != 11 || FLAGS_portable_sdk_probe_marker != value) return -2;
    return pangrova_rust_probe(value) + FLAGS_portable_sdk_probe_marker + static_cast<int>(dot);
}
