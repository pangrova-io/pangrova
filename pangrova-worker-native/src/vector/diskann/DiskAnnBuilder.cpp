// DiskAnnBuilder: Index build orchestrator implementation.

#include "vector/diskann/DiskAnnBuilder.h"

#include <chrono>
#include <filesystem>
#include <limits>
#include <stdexcept>

#include "vector/ann/RawVectorSidecar.h"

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

  // All ANN algorithms share the same bounded, cancellable raw-vector wire writer.
  const uint64_t values = vector_count * vector_dimension;
  ann::writeRawVectorSidecar(outputPath + ".vecs",
      std::span<const float>(vectors, static_cast<size_t>(values)), context.checkpoint);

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
