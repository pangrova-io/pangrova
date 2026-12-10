package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;

/** Explicit installed format role for the original admitted Iceberg metadata source only. */
@Internal
public interface IcebergCompactionPlanningFormat
        extends RecordedCompactionPlanningFactory<IcebergCompactionAdmission.PlanningSource> {}
