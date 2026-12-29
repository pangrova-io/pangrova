package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

/** Query-local read authority. Listings never load declarations or substitute for a SELECT decision. */
@Internal
public interface PlanningCatalog {
    List<String> catalogs();

    boolean hasCatalog(String catalog);

    List<String> schemas(String catalog);

    boolean hasSchema(String catalog, String schema);

    List<String> tables(String catalog, String schema);

    /** An admitted INSERT can resolve its unpublished declaration without granting a physical table read. */
    default Optional<org.pangrova.connector.api.metadata.table.ConnectorTableMetadata> unpublishedInsert(
            QualifiedTableName table) {
        return Optional.empty();
    }

    /** Only a definite absence returns empty. The reader owns admission of the physical source. */
    Optional<Selection> select(QualifiedTableName table, OptionalLong snapshot);

    record Selection(ConnectorReadSelection binding, SelectedTableRead evidence) {
        public Selection {
            if (!binding.snapshotId().equals(OptionalLong.of(evidence.snapshot()))
                    || !binding.schemaIdentity().orElseThrow().tableIdentity().equals(evidence.identity())) {
                throw new IllegalArgumentException("Read declaration differs from policy evidence");
            }
        }
    }

    /** Recheck the original owner and serving deployment on reuse of an immutable selection. */
    void requireLive(String catalog);
}
