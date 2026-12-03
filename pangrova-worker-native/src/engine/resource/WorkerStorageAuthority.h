#pragma once

#include <string>

#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Reject an object that does not belong to the admitted warehouse and storage authority.
void validateStorageLocation(const std::string& warehouse, const std::string& uri);
void validateStorageLocation(const protocol::v2::ObjectStoreExecutionBinding& binding,
                             const std::string& uri);

// Selection alone carries no provider admission. Private qualified providers
// must independently prove their original exact route before using it.
const protocol::v2::ObjectStoreExecutionBinding& selectWorkerLocalStorageAuthority(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog, const std::string& tenant);

// Select exactly one matching catalog and tenant binding before opening any dataset resource.
const protocol::v2::ObjectStoreExecutionBinding& requireWorkerLocalStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog,
    const std::string& tenant, const std::string& uri);

// Exact non-secret artifact authority is resolved to Worker-local credentials.
std::string resolveArtifactStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::ArtifactStorageAuthority& authority,
    const std::string& tenant, const std::string& uri, bool allow_root);

std::string workerLocalStorage(
    const google::protobuf::RepeatedPtrField<protocol::v2::ObjectStoreExecutionBinding>& bindings,
    const protocol::v2::CatalogExecutionBinding& catalog,
    const std::string& tenant, const std::string& uri);

}  // namespace pangrova::resource
