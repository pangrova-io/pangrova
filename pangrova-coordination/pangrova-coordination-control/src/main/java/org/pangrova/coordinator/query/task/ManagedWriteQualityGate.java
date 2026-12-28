package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority.Publication;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.query.api.session.SqlSessionAdmission;
import org.pangrova.types.value.TypedRow;

import java.util.List;
import java.util.function.Supplier;

/** Retain an opaque publication capability only for this intent and this catalog call. */
public interface ManagedWriteQualityGate {
    boolean managed(CatalogDescriptor descriptor);

    Publication authorize(ExecutionAnchor anchor, SqlSessionAdmission session, WriteCommitEntry intent,
            SchemaTableName table, Supplier<List<TypedRow>> input);
}
