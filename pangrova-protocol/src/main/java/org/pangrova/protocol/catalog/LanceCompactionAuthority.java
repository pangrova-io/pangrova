package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;

/** Private single-version Lance publication reservation under the original settled maintenance run.
 * This port grants neither Worker dispatch nor public COMPACT eligibility. */
@Internal
public interface LanceCompactionAuthority {
    interface Provider {
        LanceCompactionAuthority lanceCompactionAuthority();
    }

    /** Host-only physical output session of the exact original Worker; no public qualification. */
    MaintenanceStageObjectAuthority.Session openStageObjects(Admission admission, CompactionStageRequest request);

    /** Historical stage evidence, under the current original run; never reopens a live Worker stage. */
    MaintenanceStageObjectAuthority.Settled reopenSettledStageObjects(Admission admission, long pageOrdinal,
            CompactionStage.Receipt receipt);

    /** Candidate reservation only after every original settled stage has its exact physical result and receipts. */
    SourcePublicationReservation reserveVerifiedPublication(Admission admission,
            CompactionMaintenance.SettlementSource settlements);

    long MAX_FINAL_METADATA_BYTES = 8L * 1024 * 1024;

    /** The same original complete maintenance run owns the two frozen final SDK metadata objects. */
    FinalPublication openPublicationObjects(Admission admission, CompactionMaintenance.SettlementSource settlements);

    /** No provider or SDK permission is conveyed; this is only the original bounded physical receipt session. */
    record FinalPublication(SourcePublicationReservation reservation, Instant startedAt,
            MaintenanceStageObjectAuthority.Session objects) {
        public FinalPublication {
            Objects.requireNonNull(reservation);
            Objects.requireNonNull(startedAt);
            Objects.requireNonNull(objects);
            UUID.fromString(reservation.executionId());
        }

        /** One immutable publication per original run; the complete settlement fingerprint remains the SDK tag. */
        public UUID transactionId() { return UUID.fromString(reservation.executionId()); }
    }

    static String transactionRelativePath(SourcePublicationReservation reservation) {
        return "_transactions/" + reservation.base().version() + "-"
                + UUID.fromString(reservation.executionId()) + ".txn";
    }

    /** Private format metadata path, shared with the Native ordinary rewrite stage result. */
    static String stageResultUri(String tableRoot, UUID originalAttempt) {
        return tableRoot + "/_pangrova/maintenance/" + Objects.requireNonNull(originalAttempt) + ".rewrite";
    }

    /** The actual catalog independently reopens every original settled page and source receipt. */
    SourcePublicationReservation reservePublication(Admission admission,
            CompactionMaintenance.SettlementSource settlements);

    /** Same opaque source token used by the Lance retained table metadata and maintenance owner. */
    static TableVersionToken version(String tableId, long version, long revision) {
        return TableVersionToken.of("LANCE", tableId, Long.toString(version), Long.toString(revision));
    }

    record Admission(String principal, CompactionPlan plan, SourceSnapshot source) {
        public Admission {
            if (principal == null || principal.isBlank()) {
                throw new IllegalArgumentException("Lance maintenance requires its original principal");
            }
            Objects.requireNonNull(plan, "original plan");
            Objects.requireNonNull(source, "original accepted source");
            if (!isExactAcceptedSource(source) || !isOriginalSelection(plan, source)) {
                throw new IllegalArgumentException("Lance compaction differs from its original accepted source");
            }
        }

        private static boolean isExactAcceptedSource(SourceSnapshot source) {
            var table = source.table();
            var reference = source.reference();
            return table.version() > 0 && reference.tenant().equals(table.key().tenant())
                    && reference.tableId().equals(table.tableId()) && reference.generation() == table.generation()
                    && reference.datasetUri().equals(table.datasetUri()) && reference.version() == table.version()
                    && Arrays.equals(reference.schemaSha256(), table.schemaSha256())
                    && !reference.exactRevisionScopeSha256().isEmpty();
        }

        private static boolean isOriginalSelection(CompactionPlan plan, SourceSnapshot source) {
            var table = source.table();
            var selected = plan.table();
            return "LANCE".equals(selected.format()) && selected.formatTableUuid().equals(table.tableId())
                    && selected.location().equals(table.datasetUri())
                    && selected.schemaFingerprint().equals(HexFormat.of().formatHex(table.schemaSha256()))
                    && plan.source().equals(version(table.tableId(), table.version(), table.revision()));
        }

        /** This is the existing source reservation identity, not another durable run state. */
        public String fingerprint(String settledSha256) {
            Sha256Digests.requireSha256(settledSha256, "exact settled rewrite");
            var reference = source.reference();
            var digest = Sha256Digests.sha256();
            for (String field : new String[] {"pangrova-lance-compaction-publication-v1",
                    plan.identity().admissionSha256(), principal, reference.deployment().catalog(),
                    reference.deployment().incarnation(), Long.toString(reference.deployment().revision()),
                    reference.tenant(), reference.tableId(), Long.toString(reference.generation()),
                    reference.datasetUri(), Long.toString(reference.version()), reference.membershipId(),
                    HexFormat.of().formatHex(reference.manifestSha256()),
                    HexFormat.of().formatHex(reference.schemaSha256()),
                    reference.exactRevisionScopeSha256(), settledSha256}) {
                Sha256Digests.updateUtf8Frame(digest, field);
            }
            return HexFormat.of().formatHex(digest.digest());
        }
    }
}
