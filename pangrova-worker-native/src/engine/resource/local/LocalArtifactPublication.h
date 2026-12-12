// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <filesystem>
#include <functional>
#include <iosfwd>
#include <span>

#include "engine/resource/FileContentIdentity.h"

namespace pangrova::resource {

// Only for an already resolved local filesystem owner. Join the original
// inspected source into a private same-directory draft and publish its
// immutable name exclusively after the complete content is confirmed.
// Recurrence is an exact observation, not permission to modify a winner.
// The caller retains its original stream, scratch and task checkpoint.
void publishLocalArtifact(std::istream& source, const std::filesystem::path& path,
    const FileContentIdentity& expected, std::span<char> scratch,
    const std::function<void()>& checkpoint = {});

}  // namespace pangrova::resource
