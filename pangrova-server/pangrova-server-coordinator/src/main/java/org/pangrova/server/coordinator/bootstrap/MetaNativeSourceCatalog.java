package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.metadata.DistributedWriteAbortReceipt;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.IcebergInitialWriteSeed;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Connector-boundary aggregate for a Meta-managed source deployment. The Meta owners retain
 * all validation and identity checks; unqualified tenant/key operations that Meta authorizes
 * only with a ConnectorSession are denied. Managed Iceberg uses the SelectedNative role.
 * Meta SQL planning and SDK writes
 * consume MetaPaimonRead/MetaLanceInsert/MetaManagedInsert directly; a connector that calls
 * an unqualified operation fails with an explicit absent-capability error instead of a
 * silent empty authority.
 */
sealed class MetaNativeSourceCatalog implements ManagedSourceCatalog, StageFileSnapshotAuthority,
        PaimonServingCatalog.Provider permits MetaSelectedIcebergCatalog {
    private final CatalogDescriptor descriptor;
    private final MetaNativeDatasetAuthorities.EligibleReads eligible;
    private final MetaStageFileAuthority stageFiles;
    private final Optional<MetaPaimonServingHost> paimon;

    MetaNativeSourceCatalog(CatalogDescriptor descriptor,
            MetaNativeDatasetAuthorities.EligibleReads eligible, MetaStageFileAuthority stageFiles) {
        this(descriptor, eligible, stageFiles, (MetaPaimonServingHost) null);
    }

    MetaNativeSourceCatalog(CatalogDescriptor descriptor,
            MetaNativeDatasetAuthorities.EligibleReads eligible, MetaStageFileAuthority stageFiles,
            MetaPaimonServingHost paimon) {
        this.descriptor = Objects.requireNonNull(descriptor);
        this.eligible = Objects.requireNonNull(eligible);
        this.stageFiles = Objects.requireNonNull(stageFiles);
        this.paimon = Optional.ofNullable(paimon);
    }

    MetaNativeSourceCatalog(CatalogDescriptor descriptor,
            MetaNativeDatasetAuthorities.EligibleReads eligible, MetaStageFileAuthority stageFiles,
            CoordinatorMetaRuntime runtime, org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection projection,
            CoordinatorMetaCatalogAuthority authority) {
        this(descriptor, eligible, stageFiles,
                runtime == null || projection == null || authority == null ? null
                        : new MetaPaimonServingHost(descriptor, eligible, runtime, projection, authority));
    }

    @Override public SourceCatalogDeployment deployment() {
        return new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(), descriptor.revision());
    }

    @Override public boolean supportsRetainedIcebergEquality(RetainedIcebergSnapshot snapshot) {
        return snapshot != null && snapshot.catalog().deployment().equals(deployment())
                && eligible.equality().test(snapshot);
    }

    @Override public boolean supportsRetainedIcebergMixed(RetainedIcebergSnapshot snapshot) {
        return snapshot != null && snapshot.catalog().deployment().equals(deployment())
                && eligible.mixed().test(snapshot);
    }

    @Override public PaimonServingCatalog paimonServingCatalog() {
        return new MetaPaimonServingCatalog();
    }

    @Override public OriginalRetainedFile pinRetainedStageFile(Publication publication) {
        return stageFiles.pinRetainedStageFile(publication);
    }

    @Override public ExactObjectRevision pinRetainedStageFile(Selection selection) {
        return stageFiles.pinRetainedStageFile(selection);
    }

    @Override public ExactObjectRevision requireRetainedStageFile(Selection selection) {
        return stageFiles.requireRetainedStageFile(selection);
    }

    @Override public Optional<IcebergInitialWriteSeed> retainedIcebergInitialSeed(SourceTableKey key) {
        throw unsupported("retainedIcebergInitialSeed");
    }

    @Override public void createSchema(String tenant, String schema) { throw unsupported("createSchema"); }
    @Override public List<String> listSchemas(String tenant, String afterSchema, int limit) {
        throw unsupported("listSchemas");
    }
    @Override public boolean schemaExists(String tenant, String schema) { throw unsupported("schemaExists"); }
    @Override public List<SchemaTableName> listTables(String tenant, Optional<String> schema,
            SchemaTableName after, int limit) { throw unsupported("listTables"); }
    @Override public void create(SourceTableState table) { throw unsupported("create"); }
    @Override public Optional<SourceTableState> load(SourceTableKey key) { throw unsupported("load"); }
    @Override public void drop(SourceTableState expected) { throw unsupported("drop"); }
    @Override public SourceSnapshot snapshot(SourceTableState selector) { throw unsupported("snapshot"); }
    @Override public SourcePublicationReservation reserve(SourceTableState base, List<byte[]> fragments,
            DistributedWriteCommitContext intent) { throw unsupported("reserve"); }
    @Override public SourcePrepareInvocation issuePreparation(SourcePublicationReservation reservation,
            int pageIndex, String afterPath, String workerEndpoint, byte[] requestSha256) {
        throw unsupported("issuePreparation");
    }
    @Override public void acknowledgePreparation(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] responseSha256) { throw unsupported("acknowledgePreparation"); }
    @Override public void registerObjects(SourcePublicationReservation reservation,
            PreparedSourcePublication publication, SourceObjectPage page) { throw unsupported("registerObjects"); }
    @Override public SourceSnapshot accept(SourcePublicationReservation reservation,
            PreparedSourcePublication publication, SourceTableState next) { throw unsupported("accept"); }
    @Override public Optional<SourceSnapshot> accepted(SourceTableState base, List<byte[]> fragments,
            DistributedWriteCommitContext intent) { throw unsupported("accepted"); }
    @Override public Optional<SourceCleanupBatch> reserveCleanup(SourcePublicationReservation reservation) {
        throw unsupported("reserveCleanup");
    }
    @Override public void completeCleanup(SourcePublicationReservation reservation, SourceCleanupBatch batch) {
        throw unsupported("completeCleanup");
    }
    @Override public DistributedWriteAbortReceipt abort(SourcePublicationReservation reservation) {
        throw unsupported("abort");
    }

    private UnsupportedOperationException unsupported(String operation) {
        return new UnsupportedOperationException(
                "Meta source catalog " + operation + " requires the original authenticated Meta owner");
    }

    /**
     * Session-less SPI calls stay failed closed: they carry no live tenant/principal/query owner.
     * Session-bearing overloads delegate to the original Meta Paimon read and Dataset owners.
     */
    private final class MetaPaimonServingCatalog implements PaimonServingCatalog {
        private MetaPaimonServingHost host(String operation) {
            return paimon.orElseThrow(() -> unsupported("Paimon " + operation));
        }
        @Override public Optional<PaimonServingCatalog.Selected> select(SourceTableKey key, OptionalLong snapshot) {
            throw unsupported("Paimon select");
        }
        @Override public List<SchemaTableName> tables(String tenant) { throw unsupported("Paimon tables"); }
        @Override public void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            throw unsupported("Paimon pin");
        }
        @Override public void validate(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            throw unsupported("Paimon validate");
        }
        @Override public void revoke(PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            throw unsupported("Paimon revoke");
        }
        @Override public PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication publication,
                SnapshotPinOwner owner) { throw unsupported("Paimon acceptedRequest"); }
        @Override public List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication publication,
                SnapshotPinOwner owner, long start, int limit) { throw unsupported("Paimon members"); }
        @Override public List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication publication,
                SnapshotPinOwner owner, List<PaimonRetainedFileRead.Candidate> candidates) {
            throw unsupported("Paimon requireFiles");
        }

        @Override public Optional<PaimonServingCatalog.Selected> select(ConnectorSession session,
                SourceTableKey key, OptionalLong snapshot) {
            return host("select").select(session, key, snapshot);
        }
        @Override public Optional<PaimonServingCatalog.Initial> initial(ConnectorSession session,
                SourceTableKey key) {
            return host("initial").initial(session, key);
        }
        @Override public List<SchemaTableName> tables(ConnectorSession session, String tenant) {
            return host("tables").tables(session, tenant);
        }
        @Override public void pin(ConnectorSession session, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            host("pin").pin(session, publication, owner);
        }
        @Override public void validate(ConnectorSession session, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            host("validate").validate(session, publication, owner);
        }
        @Override public void revoke(ConnectorSession session, PaimonRetainedPublication publication,
                SnapshotPinOwner owner) {
            host("revoke").revoke(session, publication, owner);
        }
        @Override public PaimonAcceptedRequest acceptedRequest(ConnectorSession session,
                PaimonRetainedPublication publication, SnapshotPinOwner owner) {
            return host("acceptedRequest").acceptedRequest(session, publication, owner);
        }
        @Override public List<CatalogObjectMembership.Receipt> members(ConnectorSession session,
                PaimonRetainedPublication publication, SnapshotPinOwner owner, long start, int limit) {
            return host("members").members(session, publication, owner, start, limit);
        }
        @Override public List<PaimonRetainedFileRead> requireFiles(ConnectorSession session,
                PaimonRetainedPublication publication, SnapshotPinOwner owner,
                List<PaimonRetainedFileRead.Candidate> candidates) {
            return host("requireFiles").requireFiles(session, publication, owner, candidates);
        }
        @Override public boolean supportsSnapshotHistory(PaimonServingCatalog.Selected boundary) {
            return paimon.map(value -> value.supportsSnapshotHistory(boundary)).orElse(false);
        }
        @Override public boolean supportsLookupMorRead(PaimonServingCatalog.Selected boundary) {
            return paimon.map(value -> value.supportsLookupMorRead(boundary)).orElse(false);
        }
        @Override public boolean supportsManifestMetadata(PaimonServingCatalog.Selected boundary,
                MetadataTableKind kind) {
            return paimon.map(value -> value.supportsManifestMetadata(boundary, kind)).orElse(false);
        }
        @Override public boolean supportsOssLogicalRead(PaimonOssLogicalReadSource source) {
            return paimon.map(value -> value.supportsOssLogicalRead(source)).orElse(false);
        }
    }
}
