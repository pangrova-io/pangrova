#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string>

#include "engine/resource/ScopedObjectVersionReader.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::split { class ExactPaimonMorReadContext; }

namespace pangrova::resource {

// The caller selects one validated Worker-local authority before invoking a
// provider. Opening is local, with no network I/O or detached work.
using ScopedSourceReaderFactory = std::function<std::unique_ptr<ScopedObjectVersionReader>(
    const protocol::v2::DataSplit&, const protocol::v2::ObjectStoreExecutionBinding&, const std::string&)>;

// Select a provider for an already admitted immutable source. This does not
// admit a public task, authorize an artifact mutation, or open an ambient filesystem.
std::unique_ptr<ScopedObjectVersionReader> openScopedSourceReader(
    const protocol::v2::DataSplit& selected, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, const ScopedSourceReaderFactory& ossProvider = {});

// The only source of a retained MOR member is the previously validated
// original group. The normal whole-file injected factory is unchanged.
std::unique_ptr<ScopedObjectVersionReader> openScopedPaimonMorSourceReader(
    const split::ExactPaimonMorReadContext& group, size_t ordinal);

}  // namespace pangrova::resource
