package org.pangrova.connector.api.metadata.table;

import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Immutable ownership of the handle, declaration and statistics selected for one table read.
 *
 * @param handle connector-owned immutable source selector
 * @param declaration schema and declaration evidence captured at binding
 * @param statistics estimates from the selected source, with -1 denoting unknown
 * @param state distinguishes a selected snapshot, an empty view and an unversioned source
 * @param snapshotId positive data snapshot identity, present only for SNAPSHOT
 * @param sourceIdentity connector-owned evidence verified before split enumeration
 * @param schemaIdentity exact field evidence and its explicit stability scope, empty when unproven
 * @param statisticsVersion exact version of the complete table selected by this binding,
 *        comparable to a version observed for ANALYZE
 */
@Experimental
public record ConnectorReadSelection(ConnectorTableHandle handle,
        ConnectorTableReadMetadata declaration, TableStatistics statistics,
        ReadSnapshotState state, OptionalLong snapshotId, String sourceIdentity,
        Optional<ConnectorReadSchemaIdentity> schemaIdentity,
        Optional<TableVersionToken> statisticsVersion) {

    public ConnectorReadSelection {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(declaration, "declaration");
        Objects.requireNonNull(statistics, "statistics");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(snapshotId, "snapshotId");
        Objects.requireNonNull(sourceIdentity, "sourceIdentity");
        Objects.requireNonNull(schemaIdentity, "schemaIdentity");
        Objects.requireNonNull(statisticsVersion, "statisticsVersion");
        if (statisticsVersion.isPresent()
                && ((state != ReadSnapshotState.SNAPSHOT && state != ReadSnapshotState.EMPTY)
                    || declaration.declarationEvidence() != TableDeclarationEvidence.EXACT
                    || handle.incrementalRange().isPresent())) {
            throw new IllegalArgumentException("Analyzed statistics require an exact complete table version");
        }
        if ((state == ReadSnapshotState.SNAPSHOT) != snapshotId.isPresent()
                || (snapshotId.isPresent() && snapshotId.getAsLong() <= 0)) {
            throw new IllegalArgumentException("Selected data snapshot must have a positive exact identity");
        }
        if (state == ReadSnapshotState.EMPTY && statistics.rowCount() != 0) {
            throw new IllegalArgumentException("Empty read binding requires proven zero cardinality");
        }
        if (state != ReadSnapshotState.UNVERSIONED && sourceIdentity.isBlank()) {
            throw new IllegalArgumentException("Versioned read binding requires source identity evidence");
        }
        if (statistics.rowCount() < -1 || statistics.dataSize() < -1
                || statistics.sourceWorkUnits() < -1) {
            throw new IllegalArgumentException("Unknown statistics use -1, not another negative value");
        }
        if (schemaIdentity.isPresent()) {
            var evidence = schemaIdentity.orElseThrow();
            var metadata = declaration.metadata();
            if (state == ReadSnapshotState.UNVERSIONED
                    || declaration.declarationEvidence() != TableDeclarationEvidence.EXACT
                    || !evidence.fields().equals(metadata.typedColumns())
                    || !metadata.columns().equals(evidence.fields().stream()
                            .map(ConnectorTableMetadata.Column::name).toList())) {
                throw new IllegalArgumentException("Selected schema identity differs from the exact read declaration");
            }
        }
    }

    /** A description intentionally omitting catalog properties and connector credentials. */
    @Override
    public String toString() {
        return "ConnectorReadSelection[table=" + declaration.metadata().table()
                + ", state=" + state + ", snapshotId=" + snapshotId + "]";
    }
}
