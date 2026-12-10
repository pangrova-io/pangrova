package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableReadMetadata;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/** The exact historical declaration and cardinality captured by a single accepted Lance snapshot observation. */
final class LanceReadSelection {
    private LanceReadSelection() {}

    static ConnectorReadSelection capture(LanceSnapshotResolver.Selection evidence) {
        var selected = evidence.table();
        boolean empty = evidence.publication().isEmpty();
        return new ConnectorReadSelection(selected,
                new ConnectorTableReadMetadata(declaration(selected), TableDeclarationEvidence.EXACT),
                statistics(evidence),
                empty ? ReadSnapshotState.EMPTY : ReadSnapshotState.SNAPSHOT,
                empty ? OptionalLong.empty() : OptionalLong.of(selected.version()),
                evidence.sourceIdentity(), Optional.empty(), Optional.of(version(selected)), Optional.empty());
    }

    static void requireSame(LanceSnapshotResolver.Selection evidence, ConnectorReadSelection binding) {
        var actual = capture(evidence);
        if (!(binding.handle() instanceof LanceTableHandle bound)
                || !Arrays.equals(LanceCatalogStore.state(bound).payload(),
                        LanceCatalogStore.state(evidence.table()).payload())
                || !evidence.matchesSourceIdentity(binding.sourceIdentity())
                || !actual.declaration().equals(binding.declaration())
                || actual.state() != binding.state()
                || !actual.snapshotId().equals(binding.snapshotId())
                || !sameStatistics(actual.statistics(), binding.statistics())
                || !actual.schemaIdentity().equals(binding.schemaIdentity())
                || !actual.statisticsVersion().equals(binding.statisticsVersion())) {
            throw new IllegalStateException("Selected Lance manifest or declaration differs");
        }
    }

    static TableStatistics statistics(LanceSnapshotResolver.Selection evidence) {
        return new TableStatistics(evidence.table().rowCount(), -1, evidence.workUnits(), Map.of());
    }

    private static boolean sameStatistics(TableStatistics actual, TableStatistics binding) {
        // Older compiled bindings intentionally had no work-unit evidence. Unknown is not a contradictory count.
        if (binding.sourceWorkUnits() == -1) {
            return new TableStatistics(actual.rowCount(), actual.dataSize(), -1,
                    actual.columnStats()).equals(binding);
        }
        return actual.equals(binding);
    }

    static ConnectorTableMetadata declaration(LanceTableHandle table) {
        return new ConnectorTableMetadata(table.table(), table.columns().stream().map(LanceColumn::name).toList(),
                table.columns().stream().map(LanceColumn::metadata).toList(), table.properties());
    }

    static TableVersionToken version(LanceTableHandle table) {
        return LanceCompactionAuthority.version(table.tableId(), table.version(), table.revision());
    }
}
