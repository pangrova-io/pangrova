#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "engine/resource/ArtifactObjectRevision.h"
#include "pangrova/protocol/v2/task.pb.h"

namespace pangrova::resource {

// Non-secret literal route derived from the retained original receipt. It is
// not a permission or the provider's transport endpoint validation.
enum class ObjectAddressingMode { VirtualHosted, PathStyle, Cname };

struct ExactObjectRoute {
  std::string bucket;
  std::string endpoint;
  std::string region;
  ObjectAddressingMode addressing;
  bool tls;
  bool pathStyle() const { return addressing == ObjectAddressingMode::PathStyle; }
  bool cname() const { return addressing == ObjectAddressingMode::Cname; }
};

// Fixed vocabulary from the Java filesystem route contracts. Only an ordinary
// source uses the catalog warehouse itself; other profiles require a child root.
enum class ExactObjectRouteProfile {
  OrdinarySource, IcebergWarehouse, PaimonRetainedSource, ArtifactGeneration, ManagedSource,
  IcebergExternalRead,
  PaimonExternalRead,
  LanceExternalRead,
  ScalarIndex
};

struct ExactObjectRouteIdentity {
  protocol::v2::ExactObjectRevisionRef::Provider provider;
  std::string_view uri;
  std::string_view object_key;
  std::string_view scope_sha256;
  std::string_view catalog;
  std::string_view root_uri;
  ExactObjectRouteProfile profile;
};

bool boundedExactObjectField(std::string_view value, std::size_t maximum);

// Common version-envelope shape shared by exact source and artifact routes.
// Object key/root membership and task admission remain separately verified.
bool validExactObjectRevisionEnvelope(const protocol::v2::ExactObjectRevisionRef& receipt);
// The artifact wire retains the original typed S3 receipt under the already
// admitted generation owner. Missing typed fields retain the historical wire;
// this contract does not admit other providers.
void requireTypedArtifactRevision(const protocol::v2::ArtifactStorageAuthority& authority,
    const protocol::v2::ArtifactObject& object);

// Explicit ordered-cohort qualification is separate from the established
// S3-only projection. These functions retain the original provider observation
// and check the frozen authority; task admission and SDK linkage remain separate.
bool isQualifiedOssArtifact(const protocol::v2::ArtifactStorageAuthority& authority);
protocol::v2::ExactObjectRevisionRef::Provider qualifiedArtifactProvider(
    const protocol::v2::ArtifactStorageAuthority& authority);
void requireQualifiedArtifactRevision(const protocol::v2::ArtifactStorageAuthority& authority,
    const protocol::v2::ArtifactObject& object);
void projectArtifactOriginalRevision(const protocol::v2::ArtifactStorageAuthority& authority,
    const ArtifactObjectRevision& original, bool ordered, protocol::v2::ArtifactObject& object);

std::string_view exactObjectProviderName(protocol::v2::ExactObjectRevisionRef::Provider provider);

// Views point into the supplied URI, which must outlive their use.
std::pair<std::string_view, std::string_view> requireExactObjectLocation(
    protocol::v2::ExactObjectRevisionRef::Provider provider, std::string_view uri, bool root);

ExactObjectRoute requireExactObjectRoute(const ExactObjectRouteIdentity& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Original ordinary managed output includes the frozen explicit SSE policy
// in the same existing object scope digest. Never use the read profile's
// empty encryption fields to authorize this write.
ExactObjectRoute requireOrdinaryOssWriteRoute(const ExactObjectRouteIdentity& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Only a locally admitted ordinary file writer derives its original S3 scope
// from the same canonical route as custody; OSS retains its explicit SSE policy.
protocol::v2::ExactObjectRevisionRef::Provider ordinaryFileProviderFromRoot(std::string_view root);
protocol::v2::ExactObjectRevisionRef::Provider ordinaryFileProvider(
    const protocol::v2::ObjectStoreExecutionBinding& storage);
std::string originalOrdinaryFileScope(const protocol::v2::LanceWriteBinding& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);
ExactObjectRoute requireOrdinaryFileRoute(const ExactObjectRouteIdentity& original,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Read-only original accepted Blob route. This marker is generated only by the
// original Worker read owner and never borrows the ordinary write policy.
ExactObjectRoute requireQualifiedOssBlobReadRoute(
    const protocol::v2::ExactObjectRevisionRef& original, std::string_view uri,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view root,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Read-only route for Worker-admitted retained Blob result; never a private or write grant.
ExactObjectRoute requireQualifiedOssBlobResultRoute(
    const protocol::v2::ExactObjectRevisionRef& original, std::string_view uri,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view root,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Independently qualified Dataset READ. The caller supplies the original
// canonical metadata or task digest, not a Blob or ordinary provider lease.
ExactObjectRoute requireExternalLanceReadRoute(const protocol::v2::ExternalLanceReadRegistration& observed,
    const protocol::v2::LanceReadObjectReceipt& receipt, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant, std::string_view admission);

ExactObjectRoute requireQualifiedOssSelectedReadRoute(
    const protocol::v2::ExactObjectRevisionRef& original, std::string_view uri,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view root,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    std::string_view admissionSha256, bool metadataRequest);

// The manifest-only and selected single-segment BTree reads have their own
// local role. No ordinary selected Dataset or writer policy is transferable.
ExactObjectRoute requireQualifiedOssScalarReadRoute(
    const protocol::v2::AcceptedSourceSnapshotRef& accepted, const protocol::v2::LanceReadObjectReceipt& receipt,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant,
    std::string_view admissionSha256, bool metadataRequest);

// Original private Blob CREATE role and immutable owner. Input artifact roots
// retain their own scope in addition to the independently frozen target root.
struct OriginalOssBlobRoute {
  std::string datasetUri;
  std::string ownerSha256;
  protocol::v2::QualifiedLanceOssBlobWrite::OwnerRole role;
  std::optional<protocol::v2::ArtifactStorageAuthority> input;
};
ExactObjectRoute requireOriginalOssBlobRoute(const OriginalOssBlobRoute& original,
    std::string_view uri, const protocol::v2::ObjectStoreExecutionBinding& local,
    const std::string& tenant);


// Verify the explicit OSS generation scope against the actual resolved storage
// before opening a provider or accepting a cached original object. URI must
// name a real child of the frozen generation root.
ExactObjectRoute requireQualifiedOssArtifactRoute(
    const protocol::v2::ArtifactStorageAuthority& authority, std::string_view uri,
    const protocol::v2::ObjectStoreExecutionBinding& storage, const std::string& tenant);

// Private retained member/artifact route. The supplied original catalog and
// receipt remain with the trusted existing owner, not a newly created grant.
ExactObjectRoute requireRetainedExactObjectRoute(
    const protocol::v2::ExactObjectRevisionRef& original, std::string_view uri,
    const protocol::v2::CatalogExecutionBinding& catalog, std::string_view root,
    ExactObjectRouteProfile profile, const protocol::v2::ObjectStoreExecutionBinding& storage,
    const std::string& tenant);

}  // namespace pangrova::resource
