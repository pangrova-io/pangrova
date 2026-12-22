package org.pangrova.connector.runtime.classloader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.cdc.CdcWatermarkPolicyJson;
import org.pangrova.common.enums.DatasetReadStrategy;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.RelativeObjectPath;
import org.pangrova.common.validation.Preconditions;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class CommonSignatureIdentityTest {
    @TempDir Path temporary;

    @Test
    void separatePluginJarUsesSharedExactStorageAndCdcSignatures() throws Exception {
        List<Class<?>> contracts = List.of(
                CdcSourceIncarnation.class, CdcSourceInventory.class, CdcSourceInventory.PartitionExtent.class,
                CdcWatermarkPolicy.class, ExactObjectAbsenceReason.class, ExactObjectReclaimObservation.class,
                StorageAddressingMode.class, ExactObjectReclaimEvidence.class, ExactObjectRevision.class,
                ExactObjectRevision.Target.class);
        List<Class<?>> privateTypes = List.of(CommonSignatureContractFixture.class, CdcWatermarkPolicyJson.class,
                RelativeObjectPath.class, DatasetReadStrategy.class, Preconditions.class);
        Path jar = temporary.resolve("independent-plugin.jar");
        try (var output = new JarOutputStream(Files.newOutputStream(jar))) {
            for (Class<?> type : Stream.concat(contracts.stream(), privateTypes.stream()).toList()) {
                String resource = type.getName().replace('.', '/') + ".class";
                output.putNextEntry(new JarEntry(resource));
                try (var source = type.getClassLoader().getResourceAsStream(resource)) {
                    if (source == null) throw new IllegalStateException("Missing fixture class " + resource);
                    source.transferTo(output);
                }
                output.closeEntry();
            }
        }

        try (var loader = new PluginClassLoader("common-signatures", new URL[]{jar.toUri().toURL()},
                getClass().getClassLoader(), SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            for (Class<?> contract : contracts) {
                assertThat(loader.loadClass(contract.getName())).isSameAs(contract);
            }
            for (Class<?> privateType : privateTypes) {
                assertThat(loader.loadClass(privateType.getName()).getClassLoader()).isSameAs(loader);
            }
            Class<?> fixture = loader.loadClass(CommonSignatureContractFixture.class.getName());
            verifyStorageContracts(fixture);
            verifyCdcContracts(fixture);
        }
    }

    private static void verifyStorageContracts(Class<?> fixture) throws ReflectiveOperationException {
        assertThat(fixture.getMethod("addressingMode", StorageType.class, boolean.class, String.class)
                .invoke(null, StorageType.S3, true, "path-style")).isSameAs(StorageAddressingMode.PATH_STYLE);
        String digest = "a".repeat(64);
        var target = new ExactObjectRevision.Target(StorageType.S3, digest, "example/object", 12);
        var revision = target.acknowledged("version-1");
        assertThat(fixture.getMethod("revision", ExactObjectRevision.Target.class, String.class)
                .invoke(null, target, revision.versionId())).isEqualTo(revision);
        var member = new RetainedIcebergSnapshot.Member(revision, digest);
        assertThat(fixture.getMethod("retainedRevision", RetainedIcebergSnapshot.Member.class).invoke(null, member))
                .isSameAs(revision);
        var evidence = new ExactObjectReclaimEvidence(revision, digest, ExactObjectReclaimObservation.ALREADY_ABSENT,
                ExactObjectAbsenceReason.NO_SUCH_VERSION);
        var proof = new SourceCleanupAbsenceProof(digest, List.of(evidence));
        assertThat(fixture.getMethod("originalRevision", SourceCleanupAbsenceProof.class).invoke(null, proof))
                .isSameAs(revision);
    }

    private static void verifyCdcContracts(Class<?> fixture) throws ReflectiveOperationException {
        var extent = new CdcSourceInventory.PartitionExtent("events", 0, 0, 10);
        var inventory = new CdcSourceInventory("kafka", "source-1", List.of(extent));
        var policy = new CdcWatermarkPolicy(UUID.randomUUID(), Duration.ofSeconds(2), inventory);
        var range = new CdcSourceCommitIdentity.OffsetRange("events", 0, 0, 10);
        var rangeEvidence = new CdcCommitEventTimeEvidence.RangeEvidence(range, 0, 0, 0, 0,
                Optional.empty(), Optional.empty());
        var evidence = new CdcCommitEventTimeEvidence("fixture", List.of(rangeEvidence));
        var identity = new CdcSourceCommitIdentity("stream", "epoch", List.of(range),
                Optional.of(evidence), Optional.of(policy), Optional.of(inventory.physicalSource()));
        assertThat(fixture.getMethod("physicalSource", CdcSourceCommitIdentity.class).invoke(null, identity))
                .isEqualTo(inventory.physicalSource());
        assertThat(fixture.getMethod("partition", CdcSourceCommitIdentity.class).invoke(null, identity))
                .isSameAs(extent);
    }
}
