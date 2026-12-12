package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.UUID;

/** Exact metadata admission for a repeatable, paged compaction plan. */
@Experimental
public record CompactionPlan(ConnectorMaintenanceRun run, TableIdentity table, TableVersionToken source,
        String fingerprint, Budget budget) {

    private static final int MAX_REFERENCE_BYTES = 64 * 1024;
    private static final int MAX_PAGE_REFERENCE_BYTES = 8 * 1024 * 1024;
    private static final int MAX_GROUPS_PER_PAGE = 256;

    public CompactionPlan {
        Objects.requireNonNull(run, "maintenance run");
        Objects.requireNonNull(table, "physical table");
        Objects.requireNonNull(source, "source version");
        Objects.requireNonNull(budget, "admitted budget");
        Sha256Digests.requireSha256(fingerprint, "plan fingerprint");
        if (!run.versionBefore().equals(source.token()) || !table.format().equals(source.format())
                || (!table.hasFormatUuid() && (table.location().isBlank() || table.schemaFingerprint().isBlank()))) {
            throw new IllegalArgumentException("Compaction requires its exact admitted table and source version");
        }
        referenceBytes(source.format(), "source format");
        referenceBytes(source.token(), "source version");
        referenceBytes(run.holder(), "lease holder");
        metadataBytes(table.formatTableUuid(), "table UUID");
        metadataBytes(table.location(), "table location");
        metadataBytes(table.schemaFingerprint(), "schema fingerprint");
    }

    /** Compact identity of the exact admission, including source/table/lease and every budget field. */
    public record Identity(UUID tableId, UUID runId, String admissionSha256) {
        public Identity {
            Objects.requireNonNull(tableId, "table ID");
            Objects.requireNonNull(runId, "run ID");
            Sha256Digests.requireSha256(admissionSha256, "plan admission");
        }
    }

    /**
     * Computes the deterministic identity of the exact admitted plan.
     * @return the canonical run and admission digest
     */
    public Identity identity() {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-compaction-admission-v1", run.tableId().toString(), run.runId().toString(),
            run.holder(), Long.toString(run.epoch()), table.format(), table.formatTableUuid(),
            table.location(), table.schemaFingerprint(), source.format(), source.token(), fingerprint,
            Integer.toString(budget.maxGroupsPerPage()), Integer.toString(budget.maxReferenceBytesPerPage()),
            Integer.toString(budget.maxInputFilesPerGroup()), Long.toString(budget.maxInputBytesPerGroup()),
            Long.toString(budget.maxWorkingSetBytesPerGroup()), Integer.toString(budget.maxOutputFilesPerGroup()),
            Long.toString(budget.maxOutputBytesPerGroup())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return new Identity(run.tableId(), run.runId(), HexFormat.of().formatHex(digest.digest()));
    }

    /**
     * Per-page group count and variable reference byte limits, plus per-group I/O and working-set
     * limits. Fixed-width digests and counters are additionally bounded by the page group count.
     */
    public record Budget(int maxGroupsPerPage, int maxReferenceBytesPerPage, int maxInputFilesPerGroup,
            long maxInputBytesPerGroup, long maxWorkingSetBytesPerGroup, int maxOutputFilesPerGroup,
            long maxOutputBytesPerGroup) {

        public Budget {
            if (maxGroupsPerPage <= 0 || maxGroupsPerPage > MAX_GROUPS_PER_PAGE
                    || maxReferenceBytesPerPage <= 0 || maxReferenceBytesPerPage > MAX_PAGE_REFERENCE_BYTES
                    || maxInputFilesPerGroup <= 0 || maxInputBytesPerGroup <= 0 || maxWorkingSetBytesPerGroup <= 0
                    || maxOutputFilesPerGroup <= 0 || maxOutputBytesPerGroup <= 0) {
                throw new IllegalArgumentException("Invalid compaction budget");
            }
        }

        /** Maximum UTF-8 bytes for one input or output reference, before page cursor overhead. */
        public int maxReferenceBytesPerGroup() {
            return Math.min(MAX_REFERENCE_BYTES, maxReferenceBytesPerPage);
        }
    }

    /**
     * Provider-owned canonical scope. The layout digest represents, for example, the Iceberg partition spec
     * or Paimon bucket layout; the partition digest covers the exact typed partition tuple.
     * Equal scope does not imply equal work: multiple Iceberg groups may share a partition and spec.
     */
    public record Scope(String layoutFingerprint, String partitionFingerprint, OptionalInt bucket) {
        public Scope {
            Sha256Digests.requireSha256(layoutFingerprint, "layout fingerprint");
            Sha256Digests.requireSha256(partitionFingerprint, "partition fingerprint");
            Objects.requireNonNull(bucket, "bucket");
            if (bucket.isPresent() && bucket.getAsInt() < 0) {
                throw new IllegalArgumentException("Compaction bucket must not be negative");
            }
        }
    }

    /**
     * Exact ordered work unit. The inventory digest must cover all admitted input descriptors and
     * their versions. The reference resolves that immutable inventory, not a table-name rescan.
     * Counts and bytes are metadata estimates, never a substitute for Worker resource enforcement.
     */
    public record Group(long ordinal, Scope scope, String inputInventorySha256, String inputReference,
            int inputFiles, long inputBytes, long workingSetBytes) {
        public Group {
            Objects.requireNonNull(scope, "scope");
            Sha256Digests.requireSha256(inputInventorySha256, "input inventory");
            referenceBytes(inputReference, "input reference");
            if (ordinal < 0 || inputFiles <= 0 || inputBytes <= 0 || workingSetBytes <= 0) {
                throw new IllegalArgumentException("Invalid compaction group");
            }
        }
    }

    void requireGroup(Group group) {
        Objects.requireNonNull(group, "group");
        if (group.inputFiles() > budget.maxInputFilesPerGroup()
                || group.inputBytes() > budget.maxInputBytesPerGroup()
                || group.workingSetBytes() > budget.maxWorkingSetBytesPerGroup()) {
            throw new IllegalArgumentException("Compaction group exceeds admitted resources");
        }
    }

    static int referenceBytes(String value, String name) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " is absent");
        return metadataBytes(value, name);
    }

    private static int metadataBytes(String value, String name) {
        // Check character count before allocating a bounded UTF-8 encoding.
        if (value.length() > MAX_REFERENCE_BYTES || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException(name + " exceeds compaction metadata limit");
        }
        int bytes = value.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > MAX_REFERENCE_BYTES) {
            throw new IllegalArgumentException(name + " exceeds compaction metadata limit");
        }
        return bytes;
    }
}
