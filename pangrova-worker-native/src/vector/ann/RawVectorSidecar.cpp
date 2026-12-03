// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "vector/ann/RawVectorSidecar.h"

#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>

#include "vector/ann/BinaryIndexIo.h"

namespace pangrova::vector::ann {

void writeRawVectorSidecar(const std::string& path, std::span<const float> values,
                           const std::function<void()>& checkpoint) {
  if (path.empty() || !checkpoint ||
      values.size() > std::numeric_limits<size_t>::max() / sizeof(float)) {
    throw std::invalid_argument("ANN raw-vector sidecar requires a valid path, size and checkpoint");
  }
  checkpoint();
  std::ofstream output(path, std::ios::binary | std::ios::trunc);
  if (!output) throw std::runtime_error("Failed to create ANN raw-vector sidecar: " + path);
  if (!writeLittleEndianArray<float>(output, values, checkpoint)) {
    throw std::runtime_error("Failed to write ANN raw-vector sidecar: " + path);
  }
  checkpoint();
  output.flush();
  if (!output.good()) throw std::runtime_error("Failed to flush ANN raw-vector sidecar: " + path);
  output.close();
  if (!output.good() || std::filesystem::file_size(path) != values.size_bytes()) {
    throw std::runtime_error("ANN raw-vector sidecar closure or byte size differs: " + path);
  }
  checkpoint();
}

}  // namespace pangrova::vector::ann
