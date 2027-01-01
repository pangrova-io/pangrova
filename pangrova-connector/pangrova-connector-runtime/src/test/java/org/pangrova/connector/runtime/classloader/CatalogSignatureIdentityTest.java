package org.pangrova.connector.runtime.classloader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.runtime.enums.SharedPackagePolicy;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority;
import org.pangrova.protocol.catalog.PaimonCompactionStageRequest;
import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority;

import java.io.IOException;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.WildcardType;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogSignatureIdentityTest {
    @TempDir Path root;

    @Test
    void actualCatalogContractCopiesInPluginJarUseHostIdentity() throws Exception {
        var parent = getClass().getClassLoader();
        List<Class<?>> types = SharedPackagePolicy.SPI_TYPES.stream()
                .filter(name -> name.startsWith("org.pangrova.protocol.catalog."))
                .sorted().<Class<?>>map(name -> load(parent, name)).toList();
        // Explicitly list the existing shared DTO roots, including later
        // original write and fixed-output catalog contracts, not a count-only allowlist.
        assertThat(types).extracting(Class::getSimpleName).containsExactly(
                "AcceptedSourceClosure", "CatalogObjectMembership", "CatalogWriteObjectReservation",
                "CompactionPlanningRequest", "CompactionStageLocator", "CompactionStageRequest", "IcebergCatalogPublication",
                "IcebergCdcIssuedWrite", "IcebergCdcReadParent",
                "IcebergCompactionAdmission", "IcebergCompactionCatalogFormat",
                "IcebergCompactionFinalizationFormat", "IcebergCompactionPlanningFormat",
                "IcebergCompactionTerminalEvidence", "IcebergInitialSeed", "IcebergIssuedWrite",
                "IcebergOriginalSdkWriteFormat", "IcebergOriginalWriteIntent",
                "IcebergOriginalWriteParent", "IcebergTaskReadAccess",
                "LanceBlobRetention", "LanceCompactionAuthority", "LanceCompactionCatalogFormat",
                "LanceCompactionFinalAssignment",
                "LanceCompactionFinalCommand", "LanceCompactionFinalJoin", "LanceCompactionFinalWorkerLease",
                "LanceCompactionVerifiedClosure", "LanceDeclarationFormat",
                "LanceFinalizationReadPlan", "LanceOrdinaryPlanResult",
                "LanceOrdinaryRewriteGroup", "LanceRecordedCompactionPlanningFormat",
                "LanceRecordedPlanObservation", "LanceRecordedPlanningCommand",
                "LanceServingSnapshots", "LanceSourceDefinitions",
                "MaintenanceStageObjectAuthority",
                "NativeLanceRewriteLease", "OriginalSdkWriteAdmission", "OriginalSdkWriteIssuance",
                "PaimonAcceptedRequest", "PaimonAppendAuthority", "PaimonAppendSelection", "PaimonCatalogCommit",
                "PaimonCatalogFormat", "PaimonCatalogProposal", "PaimonCompactionAuthority",
                "PaimonFixedIssuedOutputs", "PaimonFixedWorkerWriteReceipt", "PaimonInitialSchema",
                "PaimonIssuedWrite", "PaimonObjectReservationAuthority", "PaimonOssLogicalReadContract",
                "PaimonOssLogicalReadSource",
                "PaimonRetainedFileRead",
                "PaimonRetainedPublication", "PaimonServingCatalog", "PaimonStageOutputCommitment",
                "PaimonStagedObject", "PaimonTaskReadAccess", "PaimonWorkerWriteReceipt",
                "RecordedCompactionPlanningFactory", "CatalogWriteObjectState", "PaimonAcceptedRequestKind");
        Path jar = root.resolve("catalog-signatures.jar");
        try (var output = new JarOutputStream(Files.newOutputStream(jar))) {
            for (var type : types) writeClass(output, type);
            writeClass(output, org.pangrova.protocol.catalog.CompactionStageFrames.class);
            writeClass(output, CatalogStorageRoutingContract.class);
            writeClass(output, org.pangrova.protocol.catalog.PaimonStageExchange.class);
            writeClass(output, PaimonHostCompactionAuthority.class);
            writeClass(output, PaimonCompactionStageRequest.class);
            writeClass(output, LanceBlobCandidateCodec.class);
            writeClass(output, org.pangrova.protocol.catalog.LanceIndexedCompactionProof.class);
            writeClass(output, org.pangrova.protocol.catalog.LanceIndexedFinalObjects.class);
            writeClass(output, org.pangrova.protocol.catalog.LanceFinalizationPlanContext.class);
            writeClass(output, org.pangrova.protocol.catalog.LanceScalarIndexEvidence.class);
            writeClass(output, LanceBlobStageAuthority.class);
            writeClass(output, LanceOrdinaryFileAuthority.class);
            writeClass(output, SourceRealtimeEventInitializationAuthority.class);
        }
        try (var loader = new PluginClassLoader("catalog-signatures", new URL[] {jar.toUri().toURL()},
                parent, SharedPackagePolicy.NARROW.resolveSharedPackages(null))) {
            for (var type : types) {
                verifyIdentity(loader, type);
                verifyPublicSignature(type);
            }
            for (var hostOnly : List.of(org.pangrova.protocol.catalog.CompactionStageFrames.class,
                    CatalogStorageRoutingContract.class, PaimonHostCompactionAuthority.class,
                    org.pangrova.protocol.catalog.PaimonStageExchange.class,
                    org.pangrova.protocol.catalog.PaimonStageExchange.LookupReserve.class,
                    PaimonHostCompactionAuthority.PublicationRecoveryGrant.class,
                    PaimonCompactionStageRequest.class, LanceBlobCandidateCodec.class, LanceBlobStageAuthority.class,
                    LanceOrdinaryFileAuthority.class, SourceRealtimeEventInitializationAuthority.class,
                    LanceBlobCandidateCodec.OriginalSelection.class,
                    org.pangrova.protocol.catalog.LanceIndexedCompactionProof.class,
                    org.pangrova.protocol.catalog.LanceIndexedFinalObjects.class,
                    org.pangrova.protocol.catalog.LanceFinalizationPlanContext.class,
                    org.pangrova.protocol.catalog.LanceScalarIndexEvidence.class)) {
                assertThat(loader.loadClass(hostOnly.getName()).getClassLoader()).isSameAs(loader);
            }
        }
    }

    private static Class<?> load(ClassLoader loader, String name) {
        try {
            return loader.loadClass(name);
        } catch (ClassNotFoundException e) {
            throw new AssertionError(e);
        }
    }

    private static void verifyIdentity(PluginClassLoader loader, Class<?> type) throws ClassNotFoundException {
        assertThat(loader.loadClass(type.getName())).isSameAs(type);
        for (var child : type.getDeclaredClasses()) verifyIdentity(loader, child);
    }

    private static void verifyPublicSignature(Class<?> type) {
        for (var method : type.getMethods()) {
            verifyCatalogType(method.getGenericReturnType());
            for (var parameter : method.getGenericParameterTypes()) verifyCatalogType(parameter);
        }
        for (var constructor : type.getConstructors()) {
            for (var parameter : constructor.getGenericParameterTypes()) verifyCatalogType(parameter);
        }
        for (var field : type.getFields()) verifyCatalogType(field.getGenericType());
        for (var parent : type.getGenericInterfaces()) verifyCatalogType(parent);
        for (var child : type.getClasses()) verifyPublicSignature(child);
    }

    private static void verifyCatalogType(Type type) {
        if (type instanceof Class<?> clazz) {
            if (clazz.isArray()) {
                verifyCatalogType(clazz.getComponentType());
            } else if (clazz.getName().startsWith("org.pangrova.")) {
                while (clazz.getEnclosingClass() != null) clazz = clazz.getEnclosingClass();
                String name = clazz.getName();
                boolean shared = SharedPackagePolicy.SPI_TYPES.contains(name)
                        || SharedPackagePolicy.SPI_PACKAGES.stream().anyMatch(prefix -> name.startsWith(prefix + "."));
                assertThat(shared).as("Catalog SPI signature dependency %s", name).isTrue();
            }
        } else if (type instanceof ParameterizedType parameterized) {
            verifyCatalogType(parameterized.getRawType());
            for (var argument : parameterized.getActualTypeArguments()) verifyCatalogType(argument);
        } else if (type instanceof GenericArrayType array) {
            verifyCatalogType(array.getGenericComponentType());
        } else if (type instanceof WildcardType wildcard) {
            for (var bound : wildcard.getUpperBounds()) verifyCatalogType(bound);
            for (var bound : wildcard.getLowerBounds()) verifyCatalogType(bound);
        }
    }

    private static void writeClass(JarOutputStream output, Class<?> type) throws IOException {
        String resource = type.getName().replace('.', '/') + ".class";
        output.putNextEntry(new JarEntry(resource));
        try (var source = java.util.Objects.requireNonNull(type.getClassLoader().getResourceAsStream(resource))) {
            source.transferTo(output);
        }
        output.closeEntry();
        for (var child : type.getDeclaredClasses()) writeClass(output, child);
    }
}
