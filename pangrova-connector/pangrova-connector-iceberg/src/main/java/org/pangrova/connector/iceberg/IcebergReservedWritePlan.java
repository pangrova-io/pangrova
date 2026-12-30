package org.pangrova.connector.iceberg;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.iceberg.enums.IcebergOverwriteScope;
import org.pangrova.connector.iceberg.handle.IcebergOutputHandleCodec;
import org.pangrova.connector.iceberg.handle.IcebergTableHandleFactory;
import org.pangrova.connector.iceberg.handle.IcebergOutputTableHandle;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.catalog.IcebergOriginalWriteIntent;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.enums.IcebergPublicationOperation;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Trusted format verifier for the original journal handle and exact current unresolved catalog deployment. */
@Internal
public final class IcebergReservedWritePlan {
    private IcebergReservedWritePlan() {}

    /** Non-secret, table-rooted route; the provider owner resolves credentials separately. */
    public static ObjectLocation location(SourceCatalogDeclaration declaration, String tableRoot) {
        var properties = declaration.properties();
        String type = properties.get("type");
        String alias = properties.get("catalog-type");
        // This selects only the physical route. The caller proves the original
        // deployment, scope and admitted membership before opening a retained view.
        String selected = type == null ? alias : type;
        if (!"iceberg".equals(declaration.provider()) || properties.containsKey("catalog-impl")
                || selected == null || type != null && alias != null && !type.equals(alias)
                || !("meta".equals(selected) || "jdbc".equals(selected))) {
            throw new IllegalArgumentException("Reserved Iceberg objects require an explicit Meta or SDK JDBC catalog");
        }
        String provider = URI.create(tableRoot).getScheme();
        StorageObjectScope.object(provider, properties.get("warehouse"), tableRoot);
        var storage = switch (provider) {
            case "s3" -> StorageType.S3;
            case "oss" -> StorageType.OSS;
            default -> throw new IllegalArgumentException("Reserved Iceberg writes require an exact object provider");
        };
        return IcebergStorageProfile.exactTableLocation(tableRoot, storage, properties);
    }

    /** The actual host resolves credentials, never changes the original non-secret retained route. */
    static StorageProfile resolvedCompactionProfile(SourceCatalogDeclaration declaration,
            CatalogObjectMembership.Scope scope, Map<String, String> resolvedCatalog) {
        if (!Objects.equals(declaration.properties().get("warehouse"), resolvedCatalog.get("warehouse"))) {
            throw new IllegalArgumentException("Iceberg planning storage route differs from the original source");
        }
        var original = location(declaration, scope.tableRoot());
        var profile = IcebergStorageProfile.from(scope.tableRoot(), original.profile().type(), resolvedCatalog);
        var resolved = new ObjectLocation(profile, profile.prefix());
        if (!Sha256Digests.equalSha256(original.revisionScopeSha256(), resolved.revisionScopeSha256())
                || !Sha256Digests.equalSha256(scope.namespaceId(), resolved.revisionScopeSha256())) {
            throw new IllegalArgumentException("Iceberg compaction storage route differs from the original source");
        }
        return profile;
    }

    static void requireDeployment(SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan) {
        if (!declaration.deployment().equals(plan.deployment())
                || !declaration.allowedTenants().isEmpty() && !declaration.allowedTenants().contains(plan.tenant())) {
            throw new IllegalArgumentException("Iceberg write plan differs from the authorized catalog deployment");
        }
    }

    /** Revalidate the actual original handle, exact storage route and each qualified immutable SDK output. */
    public static void verify(IcebergOriginalWriteIntent intent, SourceCatalogDeclaration declaration,
            CatalogWriteObjectReservation.Plan plan, String objectUri) {
        var handle = verifiedHandle(intent, declaration, plan);
        requireTable(intent, plan, handle);
        var location = location(declaration, handle.tableLocation());
        if (plan.provider() != location.profile().type()
                || !Sha256Digests.equalSha256(plan.scope().namespaceId(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("Reserved Iceberg write differs from its original exact storage route");
        }
        if (objectUri != null) requireOutput(location, handle.tableLocation(), objectUri);
    }

    static IcebergOutputTableHandle verifiedHandle(IcebergOriginalWriteIntent intent,
            SourceCatalogDeclaration declaration, CatalogWriteObjectReservation.Plan plan) {
        requireDeployment(declaration, plan);
        requireJournalIdentity(intent, plan);
        var binding = parse(intent.writeOutputBinding());
        var connector = binding.getConnector();
        var catalog = connector.getCatalog();
        var output = connector.getOutputHandle();
        var deployment = declaration.deployment();
        var codec = new IcebergOutputHandleCodec();
        if (!binding.hasConnector() || !connector.hasCatalog() || !connector.hasOutputHandle()
                || !"iceberg".equals(catalog.getConnectorProvider())
                || !deployment.catalog().equals(catalog.getCatalogName())
                || !deployment.incarnation().equals(catalog.getCatalogIncarnationId())
                || deployment.revision() != catalog.getCatalogRevision()
                || !CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), declaration)
                || !codec.typeUrl().equals(output.getTypeUrl())
                || !codec.supportsDecodeVersion(output.getCodecVersion())
                || !ProtocolChecksums.sha256(output.getPayload()).equals(output.getPayloadChecksum())) {
            throw new IllegalArgumentException("Reserved Iceberg write differs from its original catalog binding");
        }
        return (IcebergOutputTableHandle) codec.deserialize(output.getCodecVersion(),
                output.getPayload().toByteArray());
    }

    private static void requireJournalIdentity(IcebergOriginalWriteIntent intent,
            CatalogWriteObjectReservation.Plan plan) {
        if (!plan.executionId().equals(intent.queryId()) || !plan.tenant().equals(intent.tenantId())
                || !plan.fingerprint().equals(intent.commitFingerprint())
                || !plan.deployment().catalog().equals(intent.catalogName())
                || !plan.qualifiedTable().equals(intent.tableName())
                || plan.baseSnapshot() != intent.baseSnapshotId()) {
            throw new IllegalArgumentException("Iceberg write plan differs from the original journal identity");
        }
    }

    private static void requireTable(IcebergOriginalWriteIntent intent, CatalogWriteObjectReservation.Plan plan,
            IcebergOutputTableHandle handle) {
        if (handle.formatVersion() != 2 || !plan.tableUuid().toString().equals(handle.tableUuid())
                || !plan.scope().tableRoot().equals(handle.tableLocation())
                || !plan.schema().equals(handle.schemaName())
                || !plan.table().equals(handle.tableName()) || plan.baseSnapshot() != handle.baseSnapshotId()
                || !intent.writeMode().equals(handle.writeMode())
                || (!"INSERT".equals(handle.writeMode()) && !"DELETE".equals(handle.writeMode())
                    && !"OVERWRITE".equals(handle.writeMode()) && !"MERGE".equals(handle.writeMode()))) {
            throw new IllegalArgumentException("Reserved Iceberg write differs from its original v2 table handle");
        }
        if (intent.cdcSource() != null || "MERGE".equals(handle.writeMode())) {
            requireCdc(intent, handle);
        } else if (!"DELETE".equals(handle.writeMode())) {
            requireExactOperation(handle);
        }
    }

    private static void requireCdc(IcebergOriginalWriteIntent intent, IcebergOutputTableHandle handle) {
        if (intent.cdcSource() == null || intent.cdcSource().ranges().size() != 1
                || !java.util.List.of("INSERT", "MERGE").contains(handle.writeMode())
                || !handle.requiresOriginalSdkPublication() || handle.baseSnapshotId() <= 0
                || org.apache.iceberg.PartitionSpecParser.fromJson(IcebergTableHandleFactory.parseSchema(handle),
                        handle.partitionSpecJson()).isPartitioned()) {
            throw new IllegalArgumentException("Reserved Iceberg RowDelta requires its original qualified CDC range");
        }
    }

    static IcebergPublicationOperation requireExactOperation(IcebergOutputTableHandle handle) {
        var operation = IcebergPublicationOperation.require(handle.writeMode(), handle.baseSnapshotId());
        if (operation == IcebergPublicationOperation.WHOLE_TABLE_OVERWRITE
                && (handle.overwriteScope() != IcebergOverwriteScope.WHOLE_TABLE
                    || org.apache.iceberg.PartitionSpecParser.fromJson(IcebergTableHandleFactory.parseSchema(handle),
                            handle.partitionSpecJson()).isPartitioned())) {
            throw new IllegalArgumentException(
                    "Exact Iceberg overwrite requires the original unpartitioned whole-table scope");
        }
        return operation;
    }

    private static void requireOutput(ObjectLocation location, String root, String objectUri) {
        String relative = StorageObjectScope.object(location.profile().type().name().toLowerCase(Locale.ROOT),
                root, objectUri).substring(root.length() + 1);
        if (!(relative.startsWith("data/") && relative.endsWith(".parquet"))
                && !(relative.startsWith("metadata/") && (relative.endsWith(".avro")
                    || relative.endsWith(".metadata.json") || relative.endsWith(".metadata.json.gz")))) {
            throw new IllegalArgumentException("Object is outside qualified immutable Iceberg v2 SDK output layout");
        }
    }

    private static WriteOutputBinding parse(byte[] bytes) {
        try {
            return WriteOutputBinding.parseFrom(bytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException failure) {
            throw new IllegalArgumentException("Malformed original Iceberg write binding", failure);
        }
    }
}
