// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "vector/diskann/DiskAnnIndexCache.h"

#include "engine/resource/artifact/cache/ParsedArtifactCache.h"

namespace pangrova::vector::diskann {
namespace {

std::string cacheKey(const std::string& path) {
  return "diskann:" + path;
}

}  // namespace

DiskAnnIndexCache& DiskAnnIndexCache::instance() {
  static DiskAnnIndexCache cache;
  return cache;
}

std::shared_ptr<VamanaIndex> DiskAnnIndexCache::getOrLoad(
    const std::string& path,
    int64_t dimension,
    const std::function<void()>& checkpoint) {
  auto index = resource::ParsedArtifactCache::instance().getOrLoad<VamanaIndex>(
      cacheKey(path),
      [path, dimension] {
        return VamanaIndex::residentBytesFromDisk(path, dimension).value_or(0);
      },
      [path, dimension](uint64_t reservation) {
        VamanaConfig config;
        config.dimension = dimension;
        auto value = std::make_shared<VamanaIndex>(config, path);
        if (!value->loadFromDisk(path, reservation)) {
          value.reset();
        }
        return resource::ParsedArtifactCache::LoadedArtifact<VamanaIndex>{
            value, value ? value->memoryBytes() : 0};
      }, checkpoint);
  return index && index->dimension() == dimension ? index : nullptr;
}

void DiskAnnIndexCache::evict(const std::string& path) {
  resource::ParsedArtifactCache::instance().evict(cacheKey(path));
}

}  // namespace pangrova::vector::diskann
