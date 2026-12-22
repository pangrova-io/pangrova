package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;

import java.util.HexFormat;
import java.util.Objects;

/** Immutable physical finalization admission without any mutable catalog table payload. */
@Internal
public record LanceFinalizationReadPlan(CompactionPlan plan, AcceptedSourceSnapshot source, long tableRevision) {
    public LanceFinalizationReadPlan {
        Objects.requireNonNull(plan);
        Objects.requireNonNull(source);
        var table = plan.table();
        if (tableRevision <= 0 || !"LANCE".equals(table.format())
                || !table.formatTableUuid().equals(source.tableId())
                || !table.location().equals(source.datasetUri())
                || !table.schemaFingerprint().equals(HexFormat.of().formatHex(source.schemaSha256()))
                || !plan.source().equals(LanceCompactionAuthority.version(
                        source.tableId(), source.version(), tableRevision))
                || source.exactRevisionScopeSha256().isEmpty()) {
            throw new IllegalArgumentException("Lance finalization read plan differs from its exact accepted source");
        }
    }

    /** Projects the same immutable facts from a catalog-verified admission. */
    public static LanceFinalizationReadPlan from(LanceCompactionAuthority.Admission original) {
        return new LanceFinalizationReadPlan(original.plan(), original.source().reference(),
                original.source().table().revision());
    }
}
