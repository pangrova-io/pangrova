package org.pangrova.coordinator.query.task.write;

import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.query.execution.WritePolicyObservation;
import org.pangrova.metadata.connector.ConnectorCatalogHandle;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Borrow a query-owned serving connector only after selecting the exact managed write authority. */
public interface ManagedInsertAuthority {
    ConnectorMetadata metadata(QuerySession session, ConnectorSession connector, QualifiedTableName target);

    /** The source SELECT is independent of the target writer. The pin follows policy compilation. */
    record RetainedFileSource(org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot snapshot,
            org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor) {}

    default RetainedFileSource retainedFileSource(QuerySession session, QualifiedTableName source,
            long version, String field) {
        throw new SecurityException("No authorized retained FILE source");
    }

    /** A separately authorized retained-media write. The target alone never licenses a read. */
    interface OriginalMediaTarget {
        org.pangrova.metadata.api.catalog.CatalogDescriptor descriptor();
        org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits();
        long version();
        org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection();
        org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput read(
                org.pangrova.query.lifecycle.QueryStateMachine state,
                org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.MediaSelection cell);
    }

    default Optional<OriginalMediaTarget> originalMediaTarget(QuerySession session, ConnectorSession connector, QualifiedTableName target) {
        return Optional.empty();
    }

    default void bindRetainedFile(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            org.pangrova.protocol.catalog.OriginalRetainedFile file) {
        throw new SecurityException("No managed FILE input authority");
    }

    /** Verify the selected declaration, exact model deployments and Native artifact writer together. */
    void requireGeneratedPreflight(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            org.pangrova.protocol.v2.GeneratedColumnSet definitions,
            org.pangrova.security.api.identity.UserIdentity principal);

    Approval select(QuerySession session, ConnectorSession connector,
            QualifiedTableName target, WritePolicyObservation observation);

    /** Check the admitted SQL before planning. Allocation must still consume its own positive read pin. */
    default void requirePaimonMutationPreflight(QuerySession session,
            org.pangrova.query.lifecycle.QueryStateMachine state, QualifiedTableName target) {
        throw new SecurityException("No qualified foreground Paimon mutation owner");
    }

    /** No ordinary INSERT, other format or maintenance role may be used for a fixed-PK source mutation. */
    default Approval selectPaimonMutation(QuerySession session, ConnectorSession connector, QualifiedTableName target,
            String sqlMode, WritePolicyObservation observation) {
        throw new SecurityException("No qualified foreground Paimon mutation owner");
    }

    /** Issue the ordinary authorization format only for the protected literal INSERT observation. */
    static WriteAuthorizationReceipt authorize(QualifiedTableName target, WritePolicyObservation observation) {
        return authorize(target, observation, List.of(), Optional.empty());
    }

    /** Bind the selected model revisions and unmasked source grant to this exact declaration. */
    static WriteAuthorizationReceipt authorize(QualifiedTableName target, WritePolicyObservation observation,
            List<DeferredAuthorizationScope.ModelSnapshot> models,
            Optional<DeferredAuthorizationScope.TablePermission> source) {
        var declaration = observation.declaration();
        if (!observation.reads().isEmpty() || !observation.writePrivileges().equals(Set.of(Privilege.INSERT))
                || !target.equals(declaration.table()) || declaration.hasGeneratedColumns() == models.isEmpty()
                || declaration.hasGeneratedColumns() != source.isPresent()
                || source.filter(read -> !target.equals(read.table()) || read.privilege() != Privilege.SELECT
                        || read.readMode() != AuthorizedReadMode.SECURITY_TRANSFORMED
                        || read.observedPolicy().rowFilter().isPresent()
                        || read.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent))
                        .isPresent()
                || observation.synchronousInsert().isPresent()) {
            throw new SecurityException("Managed INSERT requires one exact target and no source reads");
        }
        return receipt(target, declaration, models, source);
    }

    private static WriteAuthorizationReceipt receipt(QualifiedTableName target,
            org.pangrova.connector.api.commit.WriteDeclarationSnapshot declaration,
            List<DeferredAuthorizationScope.ModelSnapshot> models,
            Optional<DeferredAuthorizationScope.TablePermission> source) {
        var grant = new DeferredAuthorizationScope.TablePermission(target, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        var permissions = source.map(read -> List.of(grant, read)).orElse(List.of(grant));
        var scope = new DeferredAuthorizationScope(permissions,
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, models)));
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(scope);
    }

    /** The SQL policy compiler must have observed exactly this unmasked original field on the same target. */
    static void requireOriginalMediaRead(QualifiedTableName target, String field,
            DeferredAuthorizationScope.TablePermission read) {
        if (field == null || field.isBlank() || !read.table().equals(target)
                || read.privilege() != Privilege.SELECT || read.readMode() != AuthorizedReadMode.SECURITY_TRANSFORMED
                || !read.columns().equals(Set.of(field)) || read.observedPolicy().rowFilter().isPresent()
                || !read.observedPolicy().columnMasks().equals(java.util.Map.of(field, Optional.empty()))) {
            throw new SecurityException("Original retained media requires its exact unmasked SELECT field");
        }
    }

    static WriteAuthorizationReceipt authorizeOriginalMedia(QualifiedTableName target, String field,
            WritePolicyObservation observation) {
        return authorizeRetained(target, target, field, observation);
    }

    static WriteAuthorizationReceipt authorizeOriginalFile(QualifiedTableName target,
            org.pangrova.protocol.catalog.OriginalRetainedFile file, WritePolicyObservation observation) {
        if (target.equals(file.source())) throw new SecurityException("FILE input requires a separate source");
        return authorizeRetained(target, file.source(), file.column(), observation);
    }

    private static WriteAuthorizationReceipt authorizeRetained(QualifiedTableName target, QualifiedTableName source,
            String field, WritePolicyObservation observation) {
        var declaration = observation.declaration();
        if (!target.equals(declaration.table()) || !observation.writePrivileges().equals(Set.of(Privilege.INSERT))
                || observation.reads().size() != 1 || declaration.hasGeneratedColumns()
                || observation.synchronousInsert().isPresent()) {
            throw new SecurityException("Original retained media requires its own foreground INSERT and SELECT");
        }
        var read = observation.reads().get(0);
        requireOriginalMediaRead(source, field, read);
        return receipt(target, declaration, List.of(), Optional.of(read));
    }

    /** Bind a full refresh to its sole, unmasked, exact source and the frozen output field roster. */
    static WriteAuthorizationReceipt authorizeRefresh(QualifiedTableName target, QualifiedTableName source,
            Set<String> fields, WritePolicyObservation observation) {
        var declaration = observation.declaration();
        if (!observation.writePrivileges().equals(Set.of(Privilege.INSERT)) || !target.equals(declaration.table())
                || observation.reads().size() != 1 || declaration.hasGeneratedColumns()
                || observation.synchronousInsert().isPresent() || !source.catalog().equals(target.catalog())
                || source.equals(target)) {
            throw new SecurityException("Missing original refresh read or write declaration");
        }
        var read = observation.reads().get(0);
        if (!source.equals(read.table()) || read.privilege() != Privilege.SELECT
                || read.readMode() != AuthorizedReadMode.SECURITY_TRANSFORMED || !fields.equals(read.columns())
                || read.observedPolicy().rowFilter().isPresent()
                || !fields.equals(read.observedPolicy().columnMasks().keySet())
                || read.observedPolicy().columnMasks().values().stream().anyMatch(Optional::isPresent)) {
            throw new SecurityException("Changed materialization source or column policy");
        }
        return receipt(target, declaration, List.of(), Optional.of(read));
    }

    /** Use the canonical receipt digest that the execution and commit authorities both retain. */
    static String authorizationSha256(WriteAuthorizationReceipt receipt) {
        var policy = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        if (!receipt.equals(DeferredAuthorizationScopeCodec.encodeWriteReceipt(policy))) {
            throw new SecurityException("Changed managed INSERT receipt");
        }
        return DeferredAuthorizationScopeCodec.sha256(policy);
    }

    /** Lance allocation must refer to exactly this authorized dataset and version. */
    interface LanceApproval extends Approval {
        org.pangrova.connector.api.metadata.SourceTableState source();
    }

    /** Original eager Native winner, not the receipt of a different writer or a file slot. */
    interface BlobExtentApproval extends LanceApproval {
        /** Real terminal from the original worker, after its source authority acknowledgement. */
        void requireReleased(org.pangrova.protocol.v2.TaskRequest task,
                org.pangrova.protocol.rest.task.TaskStatusReport report, byte[] fragment);
    }

    interface BlobGenesisApproval extends BlobExtentApproval {}
    interface BlobAppendApproval extends BlobExtentApproval {
        /** A resolved FILE is never an ordinary values or unbound original input. */
        default void requireFileInput(org.pangrova.protocol.catalog.OriginalRetainedFile input) {
            throw new SecurityException("This append has no authorized FILE input");
        }

        org.pangrova.connector.api.metadata.AcceptedSourceSnapshot originalParent();
    }

    /** Only a revalidated original Stage import may authorize a sessionless FILE append. */
    interface StageApproval extends LanceApproval {
        org.pangrova.query.api.session.StageImportWritePermit permit();
    }

    /** A managed SDK writer binds allocations to the elected owner and the exact registered output. */
    interface OriginalSdk extends Approval {
        /** Empty for all source-free append paths. A source mutation has its own original input AND output owner. */
        default void bindPaimonDeletePlan(com.google.protobuf.ByteString authorizedPlan) {
            throw new SecurityException("No original held fixed-PK DELETE");
        }

        default Optional<org.pangrova.protocol.catalog.PaimonMutationActions> paimonMutationActions() {
            return Optional.empty();
        }

        org.pangrova.execution.authority.OriginalSdkWritePlan prepare(
                org.pangrova.execution.api.ownership.ExecutionAnchor owner, String tenant, byte[] output);
    }

    /** A live binding to the exact table, catalog, writer, declaration and source revision. */
    interface Approval {
        /** Only the original signed, no-snapshot Iceberg seed may enter the ordinary first APPEND branch. */
        default boolean ordinaryIcebergAppend() { return false; }

        /** Only a frozen private refresh may enter the distinct original native REDO branch. */
        default boolean privateMaterializationNative() { return false; }

        /** Only an original foreground partitioned Iceberg target needs a frozen member inventory
         * even when its standard managed output is not the external SDK publication route. */
        default Optional<org.pangrova.execution.authority.OriginalSdkWritePlan> partitionedAppendPlan(
                org.pangrova.execution.api.ownership.ExecutionAnchor owner,String tenant,byte[] output) {
            return Optional.empty();
        }
        /** A foreground FILE copy cannot borrow a SQL session or scheduled refresh grant. */
        default Optional<QuerySession.RetainedFileAuthority> retainedFileAuthority() {
            return Optional.empty();
        }

        /** The only non-foreground statement binding allowed for a private refresh writer. */
        default Optional<org.pangrova.query.api.session.StatementAuthorityBinding> maintenanceStatementAuthority() {
            return Optional.empty();
        }

        ConnectorCatalogHandle catalog();
        ConnectorMetadata metadata();
        WriteAuthorizationReceipt receipt();
        long snapshotId();
        String tableUuid();

        /** The selected Worker must return its own attempt's one immutable storage acknowledgement. */
        void requireIssuedReceipt(org.pangrova.protocol.v2.TaskRequest task, byte[] receipt);
        /** Fresh proof for the same immutable target, SQL admission and output owner. */
        Approval requireCurrent();
    }
}
