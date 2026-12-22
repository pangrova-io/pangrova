package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.maintenance.constants.CompactionControlLimits;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.Objects;

/** Private, bounded control messages. No credentials, publisher or arbitrary SQL cross the Worker boundary. */
@Internal
public final class PaimonStageExchange {
    public static final String PATH = "/v1/internal/paimon-compaction-stage";

    private PaimonStageExchange() {}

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

    /** One original snapshot object key inside the already authenticated stage. */
    public record MemberKey(String uri) {
        private static final int MAX_URI_BYTES = 32_768;

        public MemberKey {
            if (uri == null || uri.isBlank()
                    || uri.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_URI_BYTES) {
                throw new IllegalArgumentException("Invalid original compaction member key");
            }
        }
    }

    public record Reserve(PaimonStagedObject.Plan plan, String uri, long bytes, String sha256) {}

    /** Worker requests a single typed output; the hold and role must be rechecked by the durable owner. */
    public record LookupReserve(Reserve object, PaimonLookupOutputRole role) {
        public LookupReserve {
            Objects.requireNonNull(object, "original object");
            Objects.requireNonNull(role, "original LOOKUP effect");
            Objects.requireNonNull(object.plan(), "original stage plan");
            new MemberKey(object.uri());
            if (object.bytes() <= 0 || !Sha256Digests.isSha256Hex(object.sha256())) {
                throw new IllegalArgumentException("LOOKUP output needs bounded bytes and a content commitment");
            }
        }
    }

    public record Acknowledged(PaimonStagedObject slot, ExactObjectRevision revision) {}

    public record Confirmed(PaimonStagedObject slot, ExactObjectRevision revision, String sha256) {}

    public record Seal(byte[] receipt, PaimonStageOutputCommitment outputs) {
        public Seal {
            if (receipt.length == 0 || receipt.length > CompactionControlLimits.MAX_CANONICAL_STAGE_BYTES) {
                throw new IllegalArgumentException("Invalid original compaction report");
            }
            receipt = receipt.clone();
            Objects.requireNonNull(outputs);
        }
        @Override public byte[] receipt() { return receipt.clone(); }
    }
}
