package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.SourceTableKey;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Original input for a private Iceberg compaction candidate, not a physical slot or publication authority.
 * The host must acquire it under the current maintenance lease and separately authorize every future transition.
 */
@Internal
public record IcebergCompactionAdmission(String principal, ConnectorMaintenanceRun run,
        IcebergCatalogPublication.Retained parent) {
    private static final int MAX_IDENTITY_BYTES = 8192;

    /** Distinct ordinary delete-aware format input; old plain/sorted wires are unchanged. */
    public static final int DELETE_AWARE_GROUP_WIRE_VERSION = 3;

    /** Format-owned wire recognition, not a source grant or successful original output claim. */
    public static boolean isDeleteAwareReference(CompactionPlan.Group group) {
        try {
            byte[] wire = java.util.Base64.getDecoder().decode(group.inputReference());
            return wire.length > Integer.BYTES * 2 + Long.BYTES && wire.length <= 8 * 1024 * 1024
                    && ByteBuffer.wrap(wire).getInt() == DELETE_AWARE_GROUP_WIRE_VERSION
                    && Sha256Digests.equalSha256(group.inputInventorySha256(), Sha256Digests.sha256Hex(wire));
        } catch (IllegalArgumentException malformed) {
            return false;
        }
    }


    /** The accepted parent and maintenance run must describe the same controlled table. */
    public IcebergCompactionAdmission {
        requireOriginal(principal, run, ParentReference.from(parent));
    }

    /** Header only: the original immutable accepted publication, not a second member set or authority. */
    public record ParentReference(CatalogWriteObjectReservation.Plan plan, String metadataUri, long snapshot,
            long sequence, String digest, long memberCount) {
        public ParentReference {
            Objects.requireNonNull(plan);
            requireText(metadataUri);
            Sha256Digests.requireSha256(digest, "Iceberg accepted membership");
            if (snapshot <= 0 || sequence <= 0 || memberCount <= 0
                    || memberCount > IcebergCatalogPublication.MAX_MEMBERS) {
                throw new IllegalArgumentException("Incomplete original Iceberg parent reference");
            }
        }

        static ParentReference from(IcebergCatalogPublication.Retained retained) {
            return new ParentReference(retained.plan(), retained.metadataUri(), retained.snapshot(),
                    retained.sequence(), retained.digest(), retained.members().size());
        }
    }

    /** Same original admission identity without retaining or loading all source members. */
    public record Reference(String principal, ConnectorMaintenanceRun run, ParentReference parent) {
        public Reference {
            requireOriginal(principal, run, parent);
        }

        /** Domain-separated identity is byte-for-byte the original accepted admission fingerprint. */
        public CatalogWriteObjectReservation.Plan plan() {
            var original = parent.plan();
            var deployment = original.deployment();
            var scope = original.scope();
            var digest = Sha256Digests.sha256();
            for (String field : List.of("pangrova-iceberg-compaction-admission-v1",
                    run.runId().toString(), run.tableId().toString(), principal, run.holder(),
                    Long.toString(run.epoch()), run.versionBefore(),
                    original.executionId(), original.fingerprint(), deployment.catalog(), deployment.incarnation(),
                    Long.toString(deployment.revision()), original.tenant(), original.schema(), original.table(),
                    original.tableUuid().toString(), Long.toString(original.baseSnapshot()),
                    original.provider().name(), scope.namespaceId(), scope.tableRoot(),
                    parent.metadataUri(), Long.toString(parent.snapshot()), Long.toString(parent.sequence()),
                    parent.digest())) {
                field(digest, field);
            }
            return new CatalogWriteObjectReservation.Plan(run.runId().toString(),
                    HexFormat.of().formatHex(digest.digest()), deployment, original.tenant(), original.schema(),
                    original.table(), run.tableId(), original.tableUuid(), parent.snapshot(),
                    original.provider(), scope);
        }

        /** Reconstitutes the existing complete view only when it matches this same original accepted header. */
        public IcebergCompactionAdmission materialize(IcebergCatalogPublication.Retained retained) {
            if (!parent.equals(ParentReference.from(retained))) {
                throw new IllegalArgumentException("Iceberg materialized parent differs from its original reference");
            }
            return new IcebergCompactionAdmission(principal, run, retained);
        }
    }

    public Reference reference() { return new Reference(principal, run, ParentReference.from(parent)); }

    /** Existing materialized caller uses exactly the same original header identity. */
    public CatalogWriteObjectReservation.Plan plan() { return reference().plan(); }

    private static void requireOriginal(String principal, ConnectorMaintenanceRun run, ParentReference parent) {
        Objects.requireNonNull(run);
        Objects.requireNonNull(parent);
        if (!run.tableId().equals(parent.plan().controlTableId())) {
            throw new IllegalArgumentException("Compaction run belongs to another retained table");
        }
        requireText(principal);
        requireText(run.holder());
        requireText(run.versionBefore());
    }

    private static byte[] requireText(String value) {
        if (value == null || value.isBlank() || value.length() > MAX_IDENTITY_BYTES || value.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid original compaction input identity");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > MAX_IDENTITY_BYTES) {
            throw new IllegalArgumentException("Invalid original compaction input identity");
        }
        return bytes;
    }

    private static void field(MessageDigest digest, String value) {
        byte[] bytes = requireText(value);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }

    /** The exact original input that was durably recorded; still not authority to issue object writes. */
    public record Recorded(IcebergCompactionAdmission admission, Instant admittedAt) {
        /** A recorded admission always identifies an original input and its durable catalog timestamp. */
        public Recorded {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(admittedAt);
        }

        public RecordedReference reference() { return new RecordedReference(admission.reference(), admittedAt); }
    }

    /** Same durable original admission timestamp and identity, without a source member Map. */
    public record RecordedReference(Reference admission, Instant admittedAt) {
        public RecordedReference {
            Objects.requireNonNull(admission);
            Objects.requireNonNull(admittedAt);
        }
    }

    /** Original planning metadata member lookup, internal trusted SDK owner only. */
    @FunctionalInterface
    public interface MetadataMembers {
        CatalogObjectMembership.Receipt require(String uri);
    }

    /** Existing original run-level owner; metadata-only, never a stage or publication authority. */
    public record PlanningSource(RecordedReference original, SourceCatalogDeclaration declaration,
            CompactionPlanningRequest request, Runnable requireActive, MetadataMembers members) {
        public PlanningSource {
            Objects.requireNonNull(original);
            Objects.requireNonNull(declaration);
            Objects.requireNonNull(request);
            Objects.requireNonNull(requireActive);
            Objects.requireNonNull(members);
            var admission = original.admission();
            var parent = admission.parent().plan();
            var table = request.table();
            if (!parent.deployment().equals(declaration.deployment()) || !"iceberg".equals(declaration.provider())
                    || !admission.run().equals(request.run())
                    || !admission.principal().equals(request.principal())
                    || !request.key().equals(new SourceTableKey(parent.tenant(),
                            new SchemaTableName(parent.schema(), parent.table())))
                    || !"ICEBERG".equals(table.format())
                    || !parent.tableUuid().toString().equals(table.formatTableUuid())
                    || !parent.scope().tableRoot().equals(table.location())) {
                throw new IllegalArgumentException("Iceberg planning source differs from the original retained table");
            }
        }

        public TableIdentity table() { return request.table(); }
        public CompactionPlan.Budget budget() { return request.budget(); }
    }

    /** Exact current accepted parent metadata, before decoding the original issued SDK group. */
    public record StageSource(RecordedReference original, SourceCatalogDeclaration declaration,
            CompactionStageRequest request, CatalogObjectMembership.Receipt metadata, Runnable requireActive,
            GroupMembers groups) {
        public StageSource {
            Objects.requireNonNull(original);
            Objects.requireNonNull(declaration);
            Objects.requireNonNull(request);
            Objects.requireNonNull(metadata);
            Objects.requireNonNull(requireActive);
            Objects.requireNonNull(groups);
            var admission = original.admission();
            var parent = admission.parent();
            var scope = parent.plan().scope();
            if (!declaration.deployment().equals(request.deployment())
                    || !declaration.deployment().equals(parent.plan().deployment())
                    || !"iceberg".equals(declaration.provider())
                    || !admission.run().equals(request.attempt().plan().run())
                    || !admission.principal().equals(request.principal())
                    || !request.key().equals(new SourceTableKey(parent.plan().tenant(),
                            new SchemaTableName(parent.plan().schema(), parent.plan().table())))
                    || !"ICEBERG".equals(request.attempt().plan().table().format())
                    || !parent.plan().tableUuid().toString().equals(request.attempt().plan().table().formatTableUuid())
                    || !scope.tableRoot().equals(request.attempt().plan().table().location())
                    || !parent.metadataUri().equals(metadata.uri())
                    || !scope.namespaceId().equals(metadata.namespaceId())) {
                throw new IllegalArgumentException("Iceberg stage source differs from the original retained admission");
            }
        }
    }

    /** The installed trusted SDK owner supplies only its decoded exact original canonical group. */
    @FunctionalInterface
    public interface GroupMembers {
        StageObjects open(List<CatalogObjectMembership.Required> sdkGroup);
    }

    /** The exact selected original inputs and its existing original physical stage object session. */
    public record StageObjects(Map<String, CatalogObjectMembership.Receipt> members,
            MaintenanceStageObjectAuthority.Session objects) {
        public StageObjects {
            members = Map.copyOf(members);
            Objects.requireNonNull(objects);
        }
    }

    /** Format-owned location of the original stage descriptor, never an object grant. */
    public static String stageResultUri(String tableRoot, UUID attemptId) {
        return tableRoot + "/_pangrova/maintenance/" + attemptId + ".iceberg";
    }

    /** The original durable admission and exact complete plan, before final SDK metadata preparation. */
    public record PublicationInput(RecordedReference original, CompactionPlanningRequest request, CompactionPlan plan) {
        public PublicationInput {
            Objects.requireNonNull(original);
            Objects.requireNonNull(request);
            Objects.requireNonNull(plan);
            var admission = original.admission();
            var parent = admission.parent().plan();
            if (!admission.run().equals(request.run()) || !admission.principal().equals(request.principal())
                    || !request.run().equals(plan.run()) || !request.table().equals(plan.table())
                    || !request.budget().equals(plan.budget())
                    || !request.key().equals(new SourceTableKey(parent.tenant(),
                            new SchemaTableName(parent.schema(), parent.table())))
                    || !"ICEBERG".equals(plan.table().format())
                    || !parent.tableUuid().toString().equals(plan.table().formatTableUuid())
                    || !parent.scope().tableRoot().equals(plan.table().location())) {
                throw new IllegalArgumentException("Iceberg final input differs from the original admitted plan");
            }
        }
    }

    /** Original complete, physically verified settlement. It opens no final metadata write or publication. */
    public record SettledSource(PublicationInput input, SourceCatalogDeclaration declaration,
            String settlementSha256, Runnable requireActive, SettledGroups groups) {
        public SettledSource {
            Objects.requireNonNull(input);
            Objects.requireNonNull(declaration);
            Objects.requireNonNull(requireActive);
            Objects.requireNonNull(groups);
            Sha256Digests.requireSha256(settlementSha256, "Iceberg original complete settlement");
            if (!input.original().admission().parent().plan().deployment().equals(declaration.deployment())
                    || !input.request().matchesDeployment(declaration)) {
                throw new IllegalArgumentException("Iceberg original settlement differs from its admitted catalog");
            }
        }
    }

    /** Final metadata operation of the original complete settlement, never a Worker or DML owner. */
    public record FinalMetadataSource(SettledSource settled, IcebergCatalogPublication.Retained parent,
            Map<String, CatalogObjectMembership.Receipt> admitted, CatalogWriteObjectReservation.Authority metadata) {
        public FinalMetadataSource {
            Objects.requireNonNull(settled);
            Objects.requireNonNull(parent);
            Objects.requireNonNull(metadata);
            admitted = Map.copyOf(admitted);
            var original = settled.input().original().admission();
            original.materialize(parent);
            if (!metadata.plan().equals(original.plan())
                    || admitted.size() > IcebergCatalogPublication.MAX_MEMBERS
                    || !admitted.entrySet().containsAll(parent.members().entrySet())) {
                throw new IllegalArgumentException("Final Iceberg metadata differs from the original settled input");
            }
        }
    }

    /** An SDK verified private candidate, never a catalog commit decision. */
    public record FinalCandidate(IcebergCatalogPublication.Request request, IcebergCatalogPublication.Evidence evidence,
            IcebergCompactionTerminalEvidence terminal, String settlementSha256, String manifestListUri) {
        public FinalCandidate {
            Objects.requireNonNull(request);
            Objects.requireNonNull(evidence);
            Objects.requireNonNull(terminal);
            if (manifestListUri == null || request.metadataUri().equals(manifestListUri)
                    || evidence.selected().stream().noneMatch(o -> o.uri().equals(manifestListUri))) {
                throw new IllegalArgumentException("SDK publication does not contain the current manifest list");
            }
            Sha256Digests.requireSha256(settlementSha256, "Original Iceberg physical settlement");
            if (terminal.snapshotId() != evidence.snapshotId() || terminal.sequence() != evidence.sequence()
                    || !Sha256Digests.equalSha256(terminal.membershipDigest(), evidence.membershipDigest())) {
                throw new IllegalArgumentException("Iceberg SDK result differs from its original terminal evidence");
            }
        }
    }

    /** Installed trusted format verifier, outside the short catalog transaction. */
    @FunctionalInterface
    public interface FinalPublicationVerifier {
        FinalCandidate verify(FinalMetadataSource source, CompactionMaintenance.SettlementSource settlements,
                IcebergCatalogPublication.Request candidate) throws java.io.IOException;
    }

    /** Reopens only an original already settled exact stage from the complete plan. */
    @FunctionalInterface
    public interface SettledGroups {
        MaintenanceStageObjectAuthority.Settled require(long pageOrdinal, CompactionStage.Receipt receipt);
    }

    /** Only the original issued stage can open Worker resources; planning and publication remain host-owned. */
    @FunctionalInterface
    public interface WorkerAccess {
        StageSource openIssuedStage(CompactionStageRequest original);
    }

    /** The catalog host's maintenance input port; never substitutes a provider or logical owner. */
    public interface Provider extends FinalAuthority {
        /** Read-only preview; an empty result means the table is not enrolled in the retained cohort. */
        Optional<IcebergCompactionAdmission> prepareIcebergCompaction(
                SourceTableKey key, String principal, ConnectorMaintenanceRun run);

        /** Record the same original input once under the current lease and accepted catalog parent. */
        Optional<Recorded> admitIcebergCompaction(SourceTableKey key, String principal, ConnectorMaintenanceRun run);

        /** Internal original-owner preview; no full membership or new physical grant. */
        Optional<Reference> prepareIcebergCompactionReference(
                SourceTableKey key, String principal, ConnectorMaintenanceRun run);

        /** Record the existing original input without collecting the accepted member set. */
        Optional<RecordedReference> admitIcebergCompactionReference(
                SourceTableKey key, String principal, ConnectorMaintenanceRun run);

        /** Internal SDK metadata source for the exact unchanged original Worker planning request. */
        PlanningSource openIcebergCompactionPlanning(RecordedReference original, CompactionPlanningRequest request);

        /** Original canonical V249 stage; read existing parent admission before any physical output. */
        StageSource openIcebergCompactionStage(CompactionStageRequest request);

        /** The same original sealed empty plan settles the original run, with no physical rewrite or publication. */
        void completeIcebergCompactionNoRewrite(PublicationInput input, CompactionPlanPage empty);

        /** Original complete issued/drained settlement for read-only private final preparation. */
        SettledSource openIcebergCompactionSettlements(PublicationInput input,
                CompactionMaintenance.SettlementSource settlements);

    }

    /** Exact final SDK metadata and publication only. No planning, dispatch or admission authority. */
    public interface FinalAuthority {
        /** Internal metadata staging only after all original Worker receipts have been verified and drained. */
        FinalMetadataSource openIcebergCompactionFinalMetadata(PublicationInput input,
                CompactionMaintenance.SettlementSource settlements);

        /** Installed format verification and original catalog decision; never accepts caller-supplied evidence. */
        IcebergCompactionTerminalEvidence publishIcebergCompaction(PublicationInput input,
                CompactionMaintenance.SettlementSource settlements, IcebergCatalogPublication.Request candidate)
                throws java.io.IOException;
    }
}
