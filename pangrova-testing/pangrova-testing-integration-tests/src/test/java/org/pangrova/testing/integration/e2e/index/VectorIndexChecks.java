/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.testing.integration.e2e.index;

import org.pangrova.testing.integration.e2e.index.NativeIndexE2ETestBase.IssuedTask;
import org.pangrova.testing.integration.e2e.index.NativeIndexE2ETestBase.QueryEvidence;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.generation.api.publication.GenerationManifest;
import org.pangrova.generation.api.page.GenerationSplit;
import org.pangrova.metastore.client.NativeIndexAcceptance;
import org.pangrova.server.coordinator.bootstrap.MetaNativeIndexFixture;
import org.pangrova.generation.api.output.GenerationOutput;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.FallbackPolicy;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.enums.IndexState;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Original Meta publication, issued task and Native filesystem evidence for vector SQL E2E. */
public final class VectorIndexChecks {
    @FunctionalInterface
    public interface Original { NativeIndexAcceptance.Cut read(String fqn,String index) throws java.io.IOException; }
    private final Original authority;
    private final String tenant;
    private final Path cache;
    private final boolean versioned;
    private final Map<String, Path> observed = new java.util.HashMap<>();

    public VectorIndexChecks(Original authority, String tenant, Path cache, boolean versioned) {
        this.authority = authority;
        this.tenant = tenant;
        this.cache = cache;
        this.versioned = versioned;
    }

    public IndexDescriptor findIndex(String indexName, String fqn) {
        return observed(indexName,fqn).descriptor();
    }

    private MetaNativeIndexFixture.Evidence observed(String index,String fqn) {
        try {
            var cut=authority.read(fqn,index);
            var d=cut.header();
            if(!d.scope().tenant().equals(tenant) || !String.join(".",d.scope().catalog(),d.scope().schema(),d.scope().table()).equals(fqn)
                    || !d.row().definition().name().equals(index) || d.row().definition().type()!=11)throw new IllegalStateException("Foreign Native index");
            return MetaNativeIndexFixture.verify(cut);
        }catch(java.io.IOException e){throw new java.io.UncheckedIOException(e);}
    }

    public PublishedIndex awaitPublishedVectorIndex(String indexName, String fqn) {
        org.awaitility.Awaitility.await("vector publication: " + indexName)
                .atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(250))
                .until(() -> {
                    var index = findIndex(indexName, fqn);
                    if (index.state() == IndexState.STALE || index.state() == IndexState.DROPPED) {
                        throw new IllegalStateException("Vector index cannot be used: "
                                + indexName + " state=" + index.state());
                    }
                    return index.state() == IndexState.READY;
                });
        var proof=observed(indexName,fqn);
        var descriptor=proof.descriptor();var manifest=proof.manifest().orElseThrow();
        assertThat(descriptor.state()).isEqualTo(IndexState.READY);
        assertThat(manifest.tenantId()).isEqualTo(tenant);
        assertThat(manifest.artifactId()).isEqualTo(descriptor.indexId());
        assertThat(manifest.generation()).isEqualTo(Integer.toString(descriptor.generation()));
        assertThat(manifest.sourceId()).isEqualTo(fqn);
        assertThat(manifest.sourceSnapshot()).isNotBlank().isEqualTo(descriptor.buildSnapshotId());
        assertThat(manifest.artifactType()).isEqualTo("VECTOR_INDEX");
        assertThat(proof.outputs()).as("actual Native output receipts").isNotEmpty();
        return new PublishedIndex(descriptor,manifest,proof.outputs(),proof.splits());
    }

    public double assertAnn(PublishedIndex index, QueryEvidence evidence) {
        String expectedCapability = switch (index.descriptor().properties().get("algorithm")) {
            case "DISK_ANN" -> BuiltInCapabilityIdentifiers.DISKANN_RETRIEVAL_ID;
            case "HNSW" -> BuiltInCapabilityIdentifiers.HNSW_RETRIEVAL_ID;
            case "IVF_PQ" -> BuiltInCapabilityIdentifiers.IVF_PQ_RETRIEVAL_ID;
            default -> throw new IllegalArgumentException("Unsupported functional ANN fixture algorithm");
        };
        return assertAnnCapability(index, evidence, expectedCapability);
    }

    public double assertFilteredAnn(PublishedIndex index, QueryEvidence evidence) {
        assertThat(index.descriptor().properties().get("algorithm")).isEqualTo("DISK_ANN");
        double required = assertAnnCapability(index, evidence, BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID);
        int actualOwners = 0;
        for (IssuedTask task : evidence.tasks()) {
            var bindings = task.request().getOperatorBindingsList().stream().filter(binding ->
                    binding.getCapability().getCapabilityId().equals(BuiltInCapabilityIdentifiers.FILTERED_DISKANN_RETRIEVAL_ID))
                    .toList();
            for (var binding : bindings) {
                assertThat(binding.getCapability()).isEqualTo(BuiltInCapabilityCatalog.filteredDiskAnnRetrievalPlanRef());
                assertFilteredWireContract(task.request(), binding);
                assertThat(task.report().getNativeTaskStats().getOperatorStatsList()).anySatisfy(operator -> {
                    assertThat(operator.getPlanNodeId()).isEqualTo(binding.getPlanNodeId());
                    assertThat(operator.getOperatorType()).isEqualTo("FilteredArtifactRetrieval");
                });
                actualOwners++;
            }
        }
        assertThat(actualOwners).as("actual live Native filtered retrieval operators").isPositive();
        return required;
    }

    private static void assertFilteredWireContract(TaskRequest request,
            org.pangrova.protocol.v2.OperatorBinding binding) {
        try {
            var plan = io.substrait.proto.Plan.parseFrom(request.getSubstraitPlan());
            List<org.pangrova.protocol.v2.RetrievalSourceDetail> details = new java.util.ArrayList<>();
            collectRetrievalDetails(plan, details);
            var matching = details.stream().filter(detail -> detail.getPlanNodeId()
                    .equals(binding.getPlanNodeId())).toList();
            assertThat(matching).as("actual issued filtered source wire contract").hasSize(1);
            var detail = matching.get(0);
            assertThat(detail.getInvocation().getCapability()).isEqualTo(binding.getCapability());
            assertThat(detail.getOutputLimit()).isPositive()
                    .isEqualTo(binding.getExecutionPolicy().getApproximation().getRecallK());
            assertThat(detail.getCandidateLimit()).isGreaterThanOrEqualTo(detail.getOutputLimit())
                    .isEqualTo(binding.getExecutionPolicy().getApproximation().getCandidateLimit());
            assertThat(detail.getExactRescoreLimit()).isEqualTo(detail.getCandidateLimit());
            var contract = detail.getOutputContract();
            assertThat(contract.getSchemaVersion()).isEqualTo(2);
            assertThat(contract.getIdentityKind()).isEqualTo(
                    org.pangrova.protocol.v2.CandidateIdentityKind.CANDIDATE_IDENTITY_KIND_PHYSICAL_SOURCE_ROW);
            assertThat(contract.getStableKeyFieldsList()).containsExactlyElementsOf(
                    org.pangrova.protocol.retrieval.RetrievalCandidateIdentity.PHYSICAL_FIELDS);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalStateException("Actual issued Native retrieval plan is invalid", failure);
        }
    }

    private static void collectRetrievalDetails(com.google.protobuf.Message message,
            List<org.pangrova.protocol.v2.RetrievalSourceDetail> details)
            throws com.google.protobuf.InvalidProtocolBufferException {
        if (message instanceof io.substrait.proto.ExtensionSingleRel extension
                && extension.getDetail().is(org.pangrova.protocol.v2.RelationDetailEnvelope.class)) {
            var envelope = extension.getDetail().unpack(org.pangrova.protocol.v2.RelationDetailEnvelope.class);
            if (envelope.hasRetrievalSource()) details.add(envelope.getRetrievalSource());
        }
        for (var entry : message.getAllFields().entrySet()) {
            if (entry.getKey().getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE) {
                continue;
            }
            if (entry.getKey().isRepeated()) {
                for (Object child : (List<?>) entry.getValue()) {
                    collectRetrievalDetails((com.google.protobuf.Message) child, details);
                }
            } else {
                collectRetrievalDetails((com.google.protobuf.Message) entry.getValue(), details);
            }
        }
    }

    private double assertAnnCapability(PublishedIndex index, QueryEvidence evidence, String expectedCapability) {
        var manifest = index.manifest();
        Map<String, GenerationOutput> outputs = index.outputs().stream().collect(Collectors.toMap(
                GenerationOutput::objectId, Function.identity()));
        int matchingBindings = 0;
        double requiredRecall = 0;
        for (IssuedTask task : evidence.tasks()) {
            for (var binding : task.request().getOperatorBindingsList()) {
                if (!binding.getCapability().getCapabilityId()
                        .equals(expectedCapability)) {
                    continue;
                }
                assertThat(task.request().getSecurity().getTenantId()).isEqualTo(manifest.tenantId());
                assertThat(binding.getExecutionPolicy().getFallbackPolicy())
                        .isEqualTo(FallbackPolicy.FALLBACK_POLICY_FORBID);
                assertThat(binding.getExecutionPolicy().getApproximation().getRequiredRecallAtK())
                        .isGreaterThan(0).isLessThanOrEqualTo(1);
                requiredRecall = Math.max(requiredRecall,
                        binding.getExecutionPolicy().getApproximation().getRequiredRecallAtK());
                assertThat(binding.getArtifactsList()).hasSize(1);
                var artifact = binding.getArtifacts(0);
                if(org.pangrova.protocol.catalog.NativeAnnTaskEvidence.candidate(task.request())){
                    var actual=org.pangrova.protocol.catalog.NativeAnnTaskEvidence.inspect(task.request());
                    assertThat(actual.index().toString()).isEqualTo(index.descriptor().indexId());
                    assertThat(actual.generation()).isEqualTo(index.descriptor().generation());
                    assertThat(actual.manifest().toByteArray()).containsExactly(HexFormat.of().parseHex(manifest.manifestSha256()));
                }
                assertThat(artifact.getArtifactId()).isEqualTo(index.descriptor().indexId());
                assertThat(artifact.getArtifactType()).isEqualTo("VECTOR_INDEX");
                assertThat(artifact.getGeneration()).isEqualTo(manifest.generation());
                assertThat(artifact.getSourceId()).isEqualTo(manifest.sourceId());
                assertThat(artifact.getSourceSnapshot()).isEqualTo(manifest.sourceSnapshot());
                assertThat(artifact.getManifestUri()).isEqualTo(manifest.manifestUri());
                assertThat(hex(artifact.getManifestChecksum())).isEqualTo(manifest.manifestSha256());
                PublishedGenerationBindingChecksum.verify(artifact);
                assertThat(artifact.getFormat().getFormatId()).isEqualTo(manifest.formatId());
                assertThat(artifact.getFormat().getMajorVersion()).isEqualTo(manifest.formatMajor());
                assertThat(artifact.getFormat().getMinorVersion()).isEqualTo(manifest.formatMinor());
                assertThat(HexFormat.of().formatHex(artifact.getFormat().getSchemaSha256().toByteArray()))
                        .isEqualTo(manifest.schemaSha256());
                assertThat(artifact.getFormat().getWriterBuildId()).isEqualTo(manifest.writerBuildId());
                assertThat(task.request().getSplitsList()).filteredOn(split ->
                        split.getSourceId().equals(manifest.sourceId())).isNotEmpty().allSatisfy(split ->
                                assertThat(split.getSourceSnapshot()).isEqualTo(manifest.sourceSnapshot()));
                assertThat(artifact.getSplitObjectsList()).isNotEmpty();
                for (ArtifactObject object : artifact.getSplitObjectsList()) {
                    GenerationOutput published = outputs.get(object.getObjectId());
                    assertThat(published).as("object emitted by the published Native build").isNotNull();
                    assertThat(object.getOpaqueUri()).isEqualTo(published.opaqueUri());
                    assertThat(object.getSourceObjectId()).isEqualTo(published.sourceObjectId());
                    assertThat(object.getObjectRole()).isEqualTo(published.objectRole());
                    assertThat(object.getSizeBytes()).isEqualTo(published.sizeBytes());
                    assertThat(hex(object.getChecksum())).isEqualTo(published.checksumSha256());
                    if (versioned) {
                        var authority = artifact.getOriginalIndexStorage();
                        assertThat(authority.getRequireS3Version()).isTrue();
                        assertThat(object.getS3VersionId()).isNotBlank().isNotEqualTo("null")
                                .isEqualTo(published.s3VersionId());
                        var revision = org.pangrova.protocol.storage.ObjectRevisionCodec.decode(object.getExactRevision());
                        assertThat(published.exactRevision()).contains(revision);
                        assertThat(authority.getExactRevisionScopeSha256().toByteArray())
                                .containsExactly(HexFormat.of().parseHex(revision.scopeSha256()));
                        var path = cachePath(published, authority.toByteArray(), object.toByteArray());
                        var previous = observed.putIfAbsent(published.objectId(), path);
                        if (previous != null) assertThat(path).isEqualTo(previous);
                    }
                    assertMaterialized(published);
                }
                matchingBindings++;
            }
        }
        assertThat(matchingBindings).as("issued ANN tasks; an exact result is insufficient")
                .isGreaterThan(0);
        assertPublishedSourceSplits(index, evidence);
        assertThat(findIndex(index.descriptor().indexName(), manifest.sourceId()).state())
                .isEqualTo(IndexState.READY);
        var current=observed(index.descriptor().indexName(),manifest.sourceId());
        assertThat(current.descriptor().generation()).isEqualTo(index.descriptor().generation());
        assertThat(current.manifest().orElseThrow().manifestSha256()).isEqualTo(manifest.manifestSha256());
        return requiredRecall;
    }

    /** Independently binds the exact-read oracle population to the canonical generation source rows. */
    public void assertPublishedOraclePopulation(PublishedIndex index, QueryEvidence dataset) {
        assertDatasetSnapshot(dataset, index);
        var sources = assertPublishedSourceSplits(index, dataset);
        var raw = index.outputs().stream().filter(output -> output.objectRole().equals("RAW_VECTORS")).toList();
        // The independent ANN fixtures use non-null stored FLOAT32 vectors. A
        // partial or substituted source roster must not qualify recall.
        assertThat(raw.stream().map(GenerationOutput::sourceObjectId).toList())
                .containsExactlyInAnyOrderElementsOf(sources);
        assertThat(raw.stream().mapToLong(GenerationOutput::rowCount).sum())
                .isEqualTo(dataset.rows().size());
    }

    /** Called only after the unfiltered foreground read: do not warm a cache to construct its oracle. */
    public void assertMaterializedOracleVectors(PublishedIndex index, QueryEvidence dataset) throws java.io.IOException {
        assertPublishedOraclePopulation(index, dataset);
        var exact = dataset.rows().stream().map(row -> {
            assertThat(row.get("embedding")).isInstanceOf(ColumnValue.VectorValue.class);
            return ((ColumnValue.VectorValue) row.get("embedding")).value();
        }).toList();
        var files = index.outputs().stream().filter(output -> output.objectRole().equals("RAW_VECTORS"))
                .map(output -> new MaterializedRawVectors.Sidecar(cachedObject(output), output.rowCount())).toList();
        MaterializedRawVectors.requirePopulation(exact, files);
    }

    private Set<String> assertPublishedSourceSplits(PublishedIndex index, QueryEvidence evidence) {
        var manifest = index.manifest();
        var actual = new java.util.HashMap<String, String>();
        for (var task : evidence.tasks()) {
            for (var split : task.request().getSplitsList()) {
                if (!split.getSourceId().equals(manifest.sourceId())) continue;
                assertThat(task.request().getSecurity().getTenantId()).isEqualTo(manifest.tenantId());
                assertThat(split.getSourceSnapshot()).isEqualTo(manifest.sourceSnapshot());
                String stableId = org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split);
                String previous = actual.putIfAbsent(split.getDataObjectId(), stableId);
                if (previous != null) assertThat(previous).isEqualTo(stableId);
            }
        }
        assertThat(actual).isNotEmpty();
        var stored = index.splits();
        assertThat(stored.keySet()).isEqualTo(actual.keySet());
        stored.forEach((objectId, canonical) -> {
            try {
                var split = org.pangrova.protocol.v2.DataSplit.parseFrom(canonical.canonicalSplitBytes());
                assertThat(split.getDataObjectId()).isEqualTo(objectId);
                assertThat(org.pangrova.protocol.source.DataSplitProtoCodec.requireStableSplitId(split))
                        .isEqualTo(actual.get(objectId));
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Published canonical source split is invalid", malformed);
            }
        });
        return Set.copyOf(actual.keySet());
    }

    public static void assertDatasetSnapshot(QueryEvidence dataset, PublishedIndex index) {
        var snapshots = dataset.tasks().stream().flatMap(task -> task.request().getSplitsList().stream())
                .filter(split -> split.getSourceId().equals(index.manifest().sourceId()))
                .map(split -> split.getSourceSnapshot()).collect(Collectors.toSet());
        assertThat(snapshots).containsExactly(index.manifest().sourceSnapshot());
    }

    public static void assertFunctionalRecall(List<TypedRow> exact, List<TypedRow> actual, double required) {
        Set<String> expectedIds = exact.stream().map(row -> row.getRaw("id").toString()).collect(Collectors.toSet());
        Set<String> actualIds = actual.stream().map(row -> row.getRaw("id").toString()).collect(Collectors.toSet());
        assertThat(expectedIds).isNotEmpty().hasSize(exact.size());
        assertThat(actual).hasSize(exact.size());
        assertThat(actualIds).hasSize(actual.size());
        long hits = actualIds.stream().filter(expectedIds::contains).count();
        assertThat((double) hits / expectedIds.size()).as("same-snapshot functional Recall at the issued threshold")
                .isGreaterThanOrEqualTo(required);
    }

    public static void assertExact(QueryEvidence evidence) {
        assertThat(evidence.tasks()).allSatisfy(task ->
                assertThat(task.request().getOperatorBindingsList()).allSatisfy(binding ->
                        assertThat(binding.getArtifactsList()).noneMatch(artifact ->
                                artifact.getArtifactType().equals("VECTOR_INDEX"))));
    }

    public Path cachedObject(GenerationOutput object) {
        if (versioned) {
            return java.util.Objects.requireNonNull(observed.get(object.objectId()), "Missing issued object binding");
        }
        assertThat(object.s3VersionId()).isEmpty();
        assertThat(object.exactRevision()).isEmpty();
        return cachePath(object, new byte[0], new byte[0]);
    }

    private Path cachePath(GenerationOutput object, byte[] authority, byte[] wireObject) {
        var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        digest.update("pangrova:artifact-cache:v2:".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        cacheField(digest, tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        cacheField(digest, authority);
        cacheField(digest, object.opaqueUri().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        cacheField(digest, HexFormat.of().parseHex(object.checksumSha256()));
        if (versioned) cacheField(digest, wireObject);
        String key = HexFormat.of().formatHex(digest.digest())
                + org.pangrova.common.crypto.Sha256Digests.sha256Hex("pangrova:artifact-tenant:v1:" + tenant);
        return cache.resolve(key.substring(0, 2)).resolve(key + ".bin");
    }

    private static void cacheField(MessageDigest digest, byte[] value) {
        digest.update((value.length + ":").getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        digest.update(value);
    }

    private void assertMaterialized(GenerationOutput object) {
        try {
            Path actual = cachedObject(object);
            assertThat(Files.isRegularFile(actual)).as("checksum-addressed Native materialization").isTrue();
            assertThat(Files.size(actual)).isEqualTo(object.sizeBytes());
            var digest = MessageDigest.getInstance("SHA-256");
            try (var stream = Files.newInputStream(actual)) {
                byte[] buffer = new byte[8192];
                for (int read; (read = stream.read(buffer)) >= 0;) {
                    if (read != 0) digest.update(buffer, 0, read);
                }
            }
            assertThat(HexFormat.of().formatHex(digest.digest())).isEqualTo(object.checksumSha256());
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException("Unable to verify actual Native artifact read", failure);
        }
    }

    private static String hex(Checksum checksum) {
        assertThat(checksum.getAlgorithm()).isEqualTo(Checksum.Algorithm.ALGORITHM_SHA256);
        assertThat(checksum.getDigest().size()).isEqualTo(32);
        return HexFormat.of().formatHex(checksum.getDigest().toByteArray());
    }

    public record PublishedIndex(IndexDescriptor descriptor, GenerationManifest manifest,
                                    List<GenerationOutput> outputs, Map<String,GenerationSplit> splits) {}
}
