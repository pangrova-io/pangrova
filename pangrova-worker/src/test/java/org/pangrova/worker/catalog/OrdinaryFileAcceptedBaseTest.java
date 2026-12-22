package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.NativeDatasetFileLimits;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;

import java.net.URI;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The ordinary original output and its local scope consume the installed typed accepted version. No public grant. */
class OrdinaryFileAcceptedBaseTest {
    private static final String ROOT = "oss://bucket/warehouse/events.lance";
    private static final long MIB = 1024L * 1024;

    @Test
    void sameAcceptedVersionAndOriginalSseAreProjectedFromInstalledAesPolicy() {
        verify("AES256", "");
    }

    @Test
    void sameAcceptedVersionAndOriginalSseAreProjectedFromInstalledKmsPolicy() {
        verify("KMS", "deployment-key");
    }

    private static void verify(String algorithm, String kms) {
        var props = new HashMap<>(Map.of("warehouse", "oss://bucket/warehouse",
                "native.storage.oss.endpoint", "https://localhost:9443", "native.storage.oss.region", "cn-hangzhou",
                "native.storage.oss.path-style-access", "true", "native.storage.oss.tls-enabled", "true",
                "native.storage.oss.access-key", "fixture", "native.storage.oss.secret-key", "fixture",
                "native.storage.oss.sse-type", algorithm));
        if (!kms.isEmpty()) props.put("native.storage.oss.sse-kms-key-id", kms);
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("lance")
                .setCatalogIncarnationId("instance").setCatalogRevision(5)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[] {2, 3})).build();
        var storage = NativeStorageScopeResolver.ordinaryOssWrite(catalog, "tenant", ROOT, props, props);
        String scope = HexFormat.of().formatHex(storage.getOrdinaryOssWritePolicy().getScopeSha256().toByteArray());
        String membership = Sha256Digests.sha256Hex("original-intent");
        String path = "_pangrova/prepared/" + membership + ".manifest";
        var accepted = new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "instance", 5), "tenant",
                "table", 1, ROOT, 1, path, HexFormat.of().parseHex(Sha256Digests.sha256Hex("manifest")),
                HexFormat.of().parseHex(Sha256Digests.sha256Hex("schema")), 113, "V2", membership, 5, scope);
        var revision = new ExactObjectRevision(StorageType.OSS, scope, URI.create(ROOT + "/" + path)
                .getRawPath().substring(1), "original-oss-version", accepted.manifestSize());
        var handle = new ConnectorOutputTableHandle() {
            @Override
            public Optional<NativeDatasetFileLimits> nativeDatasetFileLimits() {
                return Optional.of(new NativeDatasetFileLimits(64 * MIB, MIB, 4 * MIB));
            }

            @Override
            public Optional<AcceptedSourceSnapshot> acceptedWriteBaseSnapshot() {
                return Optional.of(accepted);
            }

            @Override
            public Optional<ExactObjectRevision> nativeDatasetFileBaseRevision() {
                return Optional.of(revision);
            }
        };
        var file = OrdinaryFileTaskLease.template(handle);
        assertThat(file.getBaseManifest().getRevision()).isEqualTo(ObjectRevisionCodec.encode(revision));
        assertThat(file.getBaseManifest().getRelativePath()).isEqualTo(path);
        var output = LanceWriteBinding.newBuilder().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setExpectedReadVersion(1).setCatalog(catalog).setDatasetUri(ROOT)
                .setBaseSnapshot(SourceSnapshotCodec.encode(accepted, catalog)).setOrdinaryFile(file).build();
        OrdinaryFileTaskLease.requireOrdinaryOperation(output);
        var replacement = output.toBuilder().setOperation(LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE);
        OrdinaryFileTaskLease.requireOrdinaryOperation(replacement.build());
        OrdinaryFileTaskLease.requireBaseStorage(replacement.build(), storage);
        assertThatThrownBy(() -> OrdinaryFileTaskLease.requireOrdinaryOperation(
                replacement.clone().setSchemaProfileValue(1).build()))
                .isInstanceOf(IllegalArgumentException.class);
        var s3 = replacement.setDatasetUri("s3://bucket/warehouse/events.lance").build();
        assertThat(org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(s3, "OVERWRITE")).isTrue();
        assertThat(org.pangrova.protocol.catalog.LanceOrdinaryFilePlan.matchesMode(s3, "INSERT")).isFalse();
        assertThatThrownBy(() -> OrdinaryFileTaskLease.requireOrdinaryOperation(s3.toBuilder()
                .setOrdinaryFile(file.toBuilder().clearBaseManifest()).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OrdinaryFileTaskLease.requireOrdinaryOperation(s3.toBuilder()
                .setSchemaProfileValue(1).build())).isInstanceOf(IllegalArgumentException.class);
        OrdinaryFileTaskLease.requireBaseStorage(output, storage);
        var maintenance = WorkerStorageRevisionScope.ordinaryMaintenanceLocation(output.getBaseSnapshot(), storage);
        assertThat(maintenance.revisionScopeSha256()).isEqualTo(scope);
        assertThatThrownBy(() -> WorkerStorageRevisionScope.ordinaryMaintenanceLocation(
                output.getBaseSnapshot().toBuilder()
                        .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])).build(),
                storage)).isInstanceOf(SecurityException.class);
        assertThat(storage.getOrdinaryOssWritePolicy().getServerSideEncryption().name()).isEqualTo(algorithm);
        assertThat(storage.getOrdinaryOssWritePolicy().getKmsKeyId()).isEqualTo(kms);
    }
}
