// DiskAnnBuilder: Index build orchestrator implementation.

#include "vector/diskann/DiskAnnBuilder.h"

#include <algorithm>
#include <chrono>
#include <bit>
#include <array>
#include <fstream>
#include <filesystem>
#include <limits>
#include <stdexcept>

namespace pangrova::vector::diskann {

DiskAnnBuilder::DiskAnnBuilder(VamanaConfig config)
    : config_(config) {}

BuildStats DiskAnnBuilder::buildFromVectors(
    const float* vectors, int64_t numVectors, int64_t dimension,
    const std::string& outputPath, const VamanaBuildContext& context) {
  if (vectors == nullptr || numVectors <= 0 || dimension <= 0 ||
      outputPath.empty() || config_.maxDegree <= 0 ||
      config_.searchListSize < config_.maxDegree || config_.alpha < 1.0 ||
      config_.alpha > 2.0 || config_.pqSubvectors <= 0 ||
      config_.pqSubvectors > dimension ||
      dimension % config_.pqSubvectors != 0 ||
      config_.pqBitsPerCode <= 0 || config_.pqBitsPerCode > 8 ||
      config_.beamWidth <= 0) {
    throw std::invalid_argument("Invalid bounded DiskANN build configuration");
  }
  const auto vector_count = static_cast<uint64_t>(numVectors);
  const auto vector_dimension = static_cast<uint64_t>(dimension);
  if (vector_count >
      std::numeric_limits<size_t>::max() / vector_dimension / sizeof(float)) {
    throw std::overflow_error("DiskANN raw-vector byte size overflows");
  }
  auto start = std::chrono::steady_clock::now();

  VamanaIndex index(config_, outputPath);
  index.build(vectors, numVectors, dimension, context);
  context.checkpoint();
  if (!index.saveToDisk(outputPath, context.checkpoint)) {
    throw std::runtime_error("Failed to save DiskANN index to: " + outputPath);
  }

  // Save companion raw vector file for reranking during search.
  std::string vecsPath = outputPath + ".vecs";
  std::ofstream vecsOut(vecsPath, std::ios::binary);
  if (!vecsOut) {
    throw std::runtime_error(
        "Failed to create DiskANN raw-vector companion: " + vecsPath);
  }
  static_assert(sizeof(float) == sizeof(uint32_t) && std::numeric_limits<float>::is_iec559);
  constexpr size_t kChunkBytes = 64 * 1024;
  const uint64_t values = vector_count * vector_dimension;
  std::array<char, kChunkBytes> converted{};
  for (uint64_t offset = 0; offset < values;) {
    context.checkpoint();
    const size_t count = static_cast<size_t>(
        std::min<uint64_t>(kChunkBytes / sizeof(float), values - offset));
    if constexpr (std::endian::native == std::endian::little) {
      vecsOut.write(reinterpret_cast<const char*>(vectors + offset),
                    static_cast<std::streamsize>(count * sizeof(float)));
    } else {
      for (size_t index = 0; index < count; ++index) {
        const uint32_t bits = std::bit_cast<uint32_t>(vectors[offset + index]);
        for (size_t byte = 0; byte < sizeof(float); ++byte) {
          converted[index * sizeof(float) + byte] = static_cast<char>((bits >> (byte * 8)) & 0xffU);
        }
      }
      vecsOut.write(converted.data(), static_cast<std::streamsize>(count * sizeof(float)));
    }
    if (!vecsOut.good()) {
      throw std::runtime_error("Failed to write DiskANN raw-vector companion: " + vecsPath);
    }
    offset += count;
  }
  vecsOut.flush();
  if (!vecsOut.good()) {
    throw std::runtime_error(
        "Failed to write DiskANN raw-vector companion: " + vecsPath);
  }

  auto end = std::chrono::steady_clock::now();
  double elapsed =
      std::chrono::duration<double>(end - start).count();

  context.checkpoint();
  const auto graphBytes = static_cast<int64_t>(std::filesystem::file_size(outputPath));
  // One actual code byte per subvector; graphBytes includes this and codebooks.
  const auto pqBytes = numVectors * config_.pqSubvectors;

  return BuildStats{
      numVectors, dimension, graphBytes, pqBytes,
      elapsed, index.medoid()};
}

}  // namespace pangrova::vector::diskann
