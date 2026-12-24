package org.pangrova.protocol.storage;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;

import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GeneratedValueOutputStorageContractTest {
    private static final String TENANT = "tenant";
    private static final String SOURCE = "physical-source";
    private static final String PAGE = "page";
    private static final long FENCE = 7;
    private static final String SCOPE = "aa".repeat(32);
    private static final String GENERATION = "11".repeat(32);
    private static final String ARTIFACT = "generated-values-" + "22".repeat(32);

    @Test
    void exactOriginalVersionedS3AndOssPhysicalPairsRetainTheirActualVersionProjection() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var template = template(provider);
            var bound = bind(template);
            var values = receipt(bound, provider, "GENERATED_VALUES", 0, "v-1");
            var locators = receipt(bound, provider, "ROW_LOCATORS", 1, "v-2");
            GeneratedValueOutputStorageContract.requireOriginalReceipts(TENANT, bound, TENANT, bound,
                    List.of(values, locators));
            GeneratedValueOutputStorageContract.requirePair(template, PAGE, FENCE, List.of(locators, values));
            var actual = GeneratedValueOutputStorageContract.requireReceiptForPage(template, PAGE, FENCE, values);
            assertThat(actual.provider()).isEqualTo(provider);
            assertThat(actual.versionId()).isEqualTo("v-1");
            assertThat(actual.scopeSha256()).isEqualTo(SCOPE);
            assertThat(values.getS3VersionId()).isEqualTo(provider == StorageType.S3 ? "v-1" : "");
        }
    }

    @Test
    void rejectsFencingScopeLatestKeyMissingRolesAndCrossTenant() {
        var template = template(StorageType.OSS);
        var bound = bind(template);
        var values = receipt(bound, StorageType.OSS, "GENERATED_VALUES", 0, "v-1");
        var locators = receipt(bound, StorageType.OSS, "ROW_LOCATORS", 1, "v-2");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template, PAGE, FENCE + 1, List.of(values, locators))).hasMessageContaining("page fence");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template, PAGE, FENCE, List.of(values, values))).hasMessageContaining("locator");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template, PAGE, FENCE, List.of(values, locators.toBuilder().setRowCount(4).build())))
                .hasMessageContaining("source rows");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template, PAGE, FENCE, List.of(values.toBuilder().clearExactRevision().build(), locators)))
                .hasMessageContaining("versioned physical role");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template, PAGE, FENCE, List.of(values.toBuilder().setExactRevision(values.getExactRevision().toBuilder()
                        .setScopeSha256(ByteString.copyFrom(new byte[32]))).build(), locators)))
                .hasMessageContaining("frozen storage authority");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requireOriginalReceipts(
                TENANT, bound, "foreign", bound, List.of(values, locators))).hasMessageContaining("source-map page owner");
        assertThatThrownBy(() -> GeneratedValueOutputStorageContract.requirePair(
                template.toBuilder().setArtifactType("VECTOR_INDEX").build(), PAGE, FENCE, List.of(values, locators)))
                .hasMessageContaining("original v3 generation");
    }

    private static ArtifactWriteBinding template(StorageType provider) {
        String prefix = provider == StorageType.S3 ? "s3://" : "oss://";
        String root = prefix + "bucket/v2/tenants/" + Sha256Digests.sha256Hex(TENANT).substring(0, 32)
                + "/artifacts/" + ARTIFACT + "/generation-" + GENERATION;
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(root)
                .setCatalog(CatalogExecutionBinding.newBuilder().setCatalogName("artifacts")
                        .setConnectorProvider("generated-output").setCatalogIncarnationId("deployment")
                        .setCatalogRevision(1).setConfigurationFingerprint(digest()))
                .setExactRevisionScopeSha256(ByteString.copyFrom(java.util.HexFormat.of().parseHex(SCOPE)))
                .setRequireS3Version(provider == StorageType.S3);
        if (provider == StorageType.OSS) authority.setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
        var original = ArtifactWriteBinding.newBuilder().setArtifactId(ARTIFACT).setArtifactType("GENERATED_COLUMN_VALUES")
                .setGeneration(GENERATION).setSourceId("table").setSourceSnapshot("42").setStagingUri(root)
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .setExecutionKind(ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD).build();
        return GeneratedValueOutputStorageContract.freezeOriginalTemplate(TENANT, authority.build(), original);
    }

    private static ArtifactWriteBinding bind(ArtifactWriteBinding template) {
        return template.toBuilder().setWorkUnitId(PAGE).setPublicationFencingToken(FENCE).setIdempotencyKey("attempt")
                .setWorkKind(ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP).addExpectedSourceObjectIds(SOURCE).build();
    }

    private static ArtifactObject receipt(ArtifactWriteBinding target, StorageType provider, String role, int ordinal,
            String version) {
        String keyUri = target.getStagingUri() + "/attempt-" + Sha256Digests.sha256Hex(PAGE + ":" + FENCE)
                + "/" + role + "-" + "00".repeat(32) + ".bin";
        var revision = new ExactObjectRevision(provider, SCOPE, URI.create(keyUri).getPath().substring(1), version, 100);
        return ArtifactObject.newBuilder().setObjectId(role).setOpaqueUri(keyUri).setObjectRole(role)
                .setOrdinal(ordinal).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setSourceObjectId(SOURCE).setRowCount(3).setSizeBytes(100).setChecksum(digest())
                .setS3VersionId(provider == StorageType.S3 ? version : "")
                .setExactRevision(ObjectRevisionCodec.encode(revision)).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }
}
