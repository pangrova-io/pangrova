package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.maintenance.CompactionControlLimits;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Private, bounded control messages. No credentials, publisher or arbitrary SQL cross the Worker boundary. */
@Internal
public final class PaimonStageExchange {
    public static final String PATH = "/v1/internal/paimon-compaction-stage";
    public static final int MAX_COMMAND_BYTES = 2 * 1024 * 1024;
    public static final int MAX_REPLY_BYTES = 16 * 1024 * 1024;

    private PaimonStageExchange() {}

    public enum Operation { OPEN, ACTIVE, MEMBERS, BEGIN, RESERVE, START, ACKNOWLEDGE, OBSERVED, CONFIRM, SEAL }

    /** A locator, never authority. The coordinator reopens the exact original assigned to the authenticated peer. */
    public record Ref(UUID run, long page, long group, UUID attempt, String requestSha256) {
        public Ref {
            Objects.requireNonNull(run);
            Objects.requireNonNull(attempt);
            if (page < 0 || group < page || !Sha256Digests.isSha256Hex(requestSha256)) {
                throw new IllegalArgumentException("Invalid original compaction locator");
            }
        }

        /** Derive the durable locator from the original admitted command. */
        public static Ref of(TaskRequest request) {
            var work = CompactionStageCodec.decodeTask(request);
            var attempt = work.attempt();
            return new Ref(attempt.plan().run().runId(), work.pageOrdinal(), attempt.group().ordinal(),
                    attempt.attemptId(), Sha256Digests.sha256Hex(request.toByteArray()));
        }
    }

    /** The original immutable accepted inputs only. Catalog credentials/configuration are never replicated. */
    public record Source(PaimonAcceptedRequest source, PaimonInitialSchema schema, Instant admittedAt,
            String fingerprint) {
        public Source {
            Objects.requireNonNull(source);
            Objects.requireNonNull(schema);
            Objects.requireNonNull(admittedAt);
            Sha256Digests.requireSha256(fingerprint, "original source");
        }

        /** Freeze the durable SDK source independently of Worker-local configuration. */
        public static Source of(PaimonCompactionAuthority.Recorded recorded) {
            var admission = recorded.admission();
            return new Source(admission.source(), admission.seed(), recorded.admittedAt(), admission.fingerprint());
        }

        /** Reopen the frozen admission against this Worker's exact catalog deployment. */
        public PaimonCompactionAuthority.Recorded reopen(TaskRequest request, SourceCatalogDeclaration catalog) {
            var work = CompactionStageCodec.decodeTask(request);
            var plan = work.attempt().plan();
            var key = new SourceTableKey(request.getSecurity().getTenantId(),
                    new SchemaTableName(work.schemaName(), work.tableName()));
            var admitted = new PaimonCompactionAuthority.Admission(key, request.getSecurity().getPrincipal(),
                    plan.run(), source, schema, catalog);
            if (!Sha256Digests.equalSha256(admitted.fingerprint(), fingerprint)) {
                throw new IllegalArgumentException("Original compaction source differs from issued task");
            }
            return new PaimonCompactionAuthority.Recorded(admitted, admittedAt);
        }
    }

    public record Page(long start, int limit) {
        public Page {
            if (start < 0 || limit <= 0 || limit > PaimonCompactionAuthority.MAX_ORIGINAL_MEMBERS_PER_PAGE) {
                throw new IllegalArgumentException("Invalid original compaction member page");
            }
        }
    }

    public record Reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256) {}

    public record Acknowledged(PaimonStagedObject slot, ExactObjectRevision revision) {}

    public record Confirmed(PaimonStagedObject slot, ExactObjectRevision revision, String sha256) {}

    public record Seal(byte[] receipt, List<CatalogObjectMembership.ExactReceipt> outputs) {
        public Seal {
            if (receipt.length == 0 || receipt.length > CompactionControlLimits.MAX_CANONICAL_STAGE_BYTES) {
                throw new IllegalArgumentException("Invalid original compaction report");
            }
            receipt = receipt.clone();
            outputs = List.copyOf(outputs);
        }
        @Override public byte[] receipt() { return receipt.clone(); }
    }
}
