package org.pangrova.connector.runtime.enums;

import org.pangrova.common.api.annotation.Experimental;

import java.util.HashSet;
import java.util.Set;

/**
 * Controls which packages are shared between the engine classloader and
 * connector plugin classloaders.
 *
 * <p>Strong version independence shares only the SPI plus the JDK. Pangrova
 * historically used a {@link #BROAD} policy that also shares Guava, Hadoop,
 * Jackson, Parquet, and ORC — convenient but it couples connector builds to
 * the engine's transitive dependency versions.</p>
 *
 * <p>This enum lets operators choose the trade-off:</p>
 * <ul>
 *   <li>{@link #BROAD} — current default, maximum compatibility with
 *       connectors that rely on engine-provided libraries.</li>
 *   <li>{@link #NARROW} — shares only domain API/SPI packages,
 *       {@code org.pangrova.common}, {@code org.pangrova.protocol}, plus
 *       logging and Arrow/Substrait (required for the data plane). Connectors
 *       must bundle their own Guava/Hadoop/etc.</li>
 *   <li>{@link #CUSTOM} — operator specifies the exact set of shared
 *       package prefixes via configuration.</li>
 * </ul>
 */
@Experimental(reason = "G-SPI-04: classloader isolation policy is evolving")
public enum SharedPackagePolicy {

    /**
     * Share a broad set of packages: Pangrova SPI + Arrow/Substrait + SLF4J +
     * Guava + Hadoop + Parquet + ORC + Jackson. This is the pre-existing
     * behaviour and the current default.
     */
    BROAD,

    /**
     * Share only the minimum: Pangrova SPI packages + Arrow/Substrait + SLF4J.
     * Connectors must shade or bundle all other dependencies.
     */
    NARROW,

    /**
     * Share a user-specified set of package prefixes configured via
     * {@code connector.classloader.shared-packages}.
     */
    CUSTOM;

    /** Packages always shared regardless of policy (the SPI contract). */
    public static final Set<String> SPI_PACKAGES = Set.of(
            "org.pangrova.ai.api",
            "org.pangrova.batch.api",
            "org.pangrova.common.api.annotation",
            "org.pangrova.connector.api",
            "org.pangrova.coordination.api",
            "org.pangrova.filesystem.api",
            "org.pangrova.function.api",
            "org.pangrova.governance.api.lineage",
            "org.pangrova.indexing.api",
            "org.pangrova.protocol.catalog.enums",
            "org.pangrova.protocol.source.enums",
            "org.pangrova.protocol.v2",
            "org.pangrova.query.api",
            "org.pangrova.security.api",
            "org.pangrova.streaming.api",
            "org.pangrova.types",
            "com.google.protobuf");

    /** Signature dependencies outside the dedicated API packages. Includes their nested value types. */
    public static final Set<String> SPI_TYPES = Set.of(
            "org.pangrova.common.cdc.CdcSourceIncarnation",
            "org.pangrova.common.cdc.CdcSourceInventory",
            "org.pangrova.common.cdc.CdcWatermarkPolicy",
            "org.pangrova.common.client.query.PublicQuerySettingSchema",
            "org.pangrova.common.client.result.ResultEndpoint",
            "org.pangrova.common.concurrency.NotThreadSafe",
            "org.pangrova.common.concurrency.ThreadSafe",
            "org.pangrova.common.enums.ExactObjectAbsenceReason",
            "org.pangrova.common.enums.ExactObjectReclaimObservation",
            "org.pangrova.common.enums.PangrovaErrorCode",
            "org.pangrova.common.enums.StorageAddressingMode",
            "org.pangrova.common.enums.StorageType",
            "org.pangrova.common.exception.PangrovaException",
            "org.pangrova.common.exception.StaleEpochException",
            "org.pangrova.common.file.CopyFileCommitClaim",
            "org.pangrova.common.file.CopyFilePublication",
            "org.pangrova.common.file.ExactObjectReclaimEvidence",
            "org.pangrova.common.file.ExactObjectRevision",
            "org.pangrova.common.session.SessionContext",
            "org.pangrova.execution.api.identity.QueryId",
            "org.pangrova.execution.api.ownership.ExecutionAnchor",
            "org.pangrova.governance.api.enums.ColumnDerivationKind",
            "org.pangrova.governance.api.enums.LineageDeliveryMode",
            "org.pangrova.governance.api.enums.LineageEventType",
            "org.pangrova.observability.api.tracing.ExecutionTraceContext",
            "org.pangrova.observability.api.tracing.Scope",
            "org.pangrova.protocol.catalog.AcceptedSourceClosure",
            "org.pangrova.protocol.catalog.CatalogObjectMembership",
            "org.pangrova.protocol.catalog.CatalogWriteObjectReservation",
            "org.pangrova.protocol.catalog.CompactionPlanningRequest",
            "org.pangrova.protocol.catalog.CompactionStageLocator",
            "org.pangrova.protocol.catalog.CompactionStageRequest",
            "org.pangrova.protocol.catalog.IcebergCatalogPublication",
            "org.pangrova.protocol.catalog.IcebergCdcIssuedWrite",
            "org.pangrova.protocol.catalog.IcebergCdcReadParent",
            "org.pangrova.protocol.catalog.IcebergCompactionAdmission",
            "org.pangrova.protocol.catalog.IcebergCompactionCatalogFormat",
            "org.pangrova.protocol.catalog.IcebergCompactionFinalizationFormat",
            "org.pangrova.protocol.catalog.IcebergCompactionPlanningFormat",
            "org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence",
            "org.pangrova.protocol.catalog.IcebergInitialSeed",
            "org.pangrova.protocol.catalog.IcebergIssuedWrite",
            "org.pangrova.protocol.catalog.IcebergOriginalSdkWriteFormat",
            "org.pangrova.protocol.catalog.IcebergOriginalWriteIntent",
            "org.pangrova.protocol.catalog.IcebergOriginalWriteParent",
            "org.pangrova.protocol.catalog.IcebergTaskReadAccess",
            "org.pangrova.protocol.catalog.LanceBlobRetention",
            "org.pangrova.protocol.catalog.LanceCompactionAuthority",
            "org.pangrova.protocol.catalog.LanceCompactionCatalogFormat",
            "org.pangrova.protocol.catalog.LanceCompactionFinalAssignment",
            "org.pangrova.protocol.catalog.LanceCompactionFinalCommand",
            "org.pangrova.protocol.catalog.LanceCompactionFinalJoin",
            "org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease",
            "org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure",
            "org.pangrova.protocol.catalog.LanceFinalizationReadPlan",
            "org.pangrova.protocol.catalog.LanceOrdinaryPlanResult",
            "org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup",
            "org.pangrova.protocol.catalog.LanceDeclarationFormat",
            "org.pangrova.protocol.catalog.LanceRecordedCompactionPlanningFormat",
            "org.pangrova.protocol.catalog.LanceRecordedPlanObservation",
            "org.pangrova.protocol.catalog.LanceRecordedPlanningCommand",
            "org.pangrova.protocol.catalog.LanceServingSnapshots",
            "org.pangrova.protocol.catalog.LanceSourceDefinitions",
            "org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority",
            "org.pangrova.protocol.catalog.NativeLanceRewriteLease",
            "org.pangrova.protocol.catalog.OriginalSdkWriteAdmission",
            "org.pangrova.protocol.catalog.OriginalSdkWriteIssuance",
            "org.pangrova.protocol.catalog.PaimonAcceptedRequest",
            "org.pangrova.protocol.catalog.PaimonAppendAuthority",
            "org.pangrova.protocol.catalog.PaimonAppendSelection",
            "org.pangrova.protocol.catalog.PaimonCatalogCommit",
            "org.pangrova.protocol.catalog.PaimonCatalogFormat",
            "org.pangrova.protocol.catalog.PaimonCatalogProposal",
            "org.pangrova.protocol.catalog.PaimonCompactionAuthority",
            "org.pangrova.protocol.catalog.PaimonFixedIssuedOutputs",
            "org.pangrova.protocol.catalog.PaimonFixedWorkerWriteReceipt",
            "org.pangrova.protocol.catalog.PaimonInitialSchema",
            "org.pangrova.protocol.catalog.PaimonIssuedWrite",
            "org.pangrova.protocol.catalog.PaimonObjectReservationAuthority",
            "org.pangrova.protocol.catalog.PaimonOssLogicalReadSource",
            "org.pangrova.protocol.catalog.PaimonRetainedFileRead",
            "org.pangrova.protocol.catalog.PaimonRetainedPublication",
            "org.pangrova.protocol.catalog.PaimonServingCatalog",
            "org.pangrova.protocol.catalog.PaimonStageOutputCommitment",
            "org.pangrova.protocol.catalog.PaimonStagedObject",
            "org.pangrova.protocol.catalog.PaimonTaskReadAccess",
            "org.pangrova.protocol.catalog.PaimonWorkerWriteReceipt",
            "org.pangrova.protocol.catalog.RecordedCompactionPlanningFactory",
            "org.pangrova.protocol.catalog.enums.CatalogWriteObjectState",
            "org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind",
            "org.pangrova.protocol.execution.AiTaskLifecycle",
            "org.pangrova.protocol.execution.identity.WorkerExecutionIdentity",
            "org.pangrova.protocol.maintenance.CompactionCatalogFormat",
            "org.pangrova.protocol.maintenance.CompactionStageCodec",
            "org.pangrova.protocol.maintenance.CompactionWorkerResources",
            "org.pangrova.protocol.source.CanonicalConnectorSplit",
            "org.pangrova.protocol.catalog.PaimonOssLogicalReadContract");

    /** The exact same interface roots used when resolving parent-first signature dependencies. */
    public static boolean isExplicitSpiType(String name) {
        int nested = name.indexOf('$');
        String topLevel = nested >= 0 ? name.substring(0, nested) : name;
        return SPI_TYPES.contains(topLevel);
    }

    /** Existing parent-first SPI identity, also used to preserve host port capabilities. */
    public static boolean isSpiType(String name) {
        return isExplicitSpiType(name) || SPI_PACKAGES.stream()
                .anyMatch(prefix -> name.startsWith(prefix.endsWith(".") ? prefix : prefix + "."));
    }

    /** Packages shared by both BROAD and NARROW (engine data-plane essentials). */
    public static final Set<String> BASELINE_SHARED_PACKAGES = Set.of(
            "org.apache.arrow", "io.substrait", "org.slf4j");

    /** Additional packages shared only in BROAD mode. */
    public static final Set<String> BROAD_EXTRA_PACKAGES = Set.of(
            "com.google.common", "org.apache.hadoop", "org.apache.parquet",
            "org.apache.orc", "com.fasterxml.jackson");

    /**
     * Returns the effective shared-package prefixes for this policy.
     *
     * @param customPackages the custom package set; only used when the policy
     *                       is {@link #CUSTOM}, may be {@code null} otherwise
     * @return an unmodifiable set of package prefixes
     * @throws IllegalStateException if the policy is CUSTOM and
     *                               {@code customPackages} is null or empty
     */
    public Set<String> resolveSharedPackages(Set<String> customPackages) {
        return switch (this) {
            case NARROW -> BASELINE_SHARED_PACKAGES;
            case BROAD -> {
                var merged = new HashSet<>(BASELINE_SHARED_PACKAGES);
                merged.addAll(BROAD_EXTRA_PACKAGES);
                yield Set.copyOf(merged);
            }
            case CUSTOM -> {
                if (customPackages == null || customPackages.isEmpty()) {
                    throw new IllegalStateException(
                            "SharedPackagePolicy.CUSTOM requires a non-empty "
                                + "set of custom packages (connector.classloader.shared-packages)");
                }
                var merged = new HashSet<>(BASELINE_SHARED_PACKAGES);
                merged.addAll(customPackages);
                yield Set.copyOf(merged);
            }
        };
    }
}
