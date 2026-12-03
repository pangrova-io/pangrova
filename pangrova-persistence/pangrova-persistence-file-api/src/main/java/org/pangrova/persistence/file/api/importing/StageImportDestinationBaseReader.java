package org.pangrova.persistence.file.api.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.table.api.ownership.TableControlRecord;

/** Opens an independent read transaction only when initially capturing the current destination base. */
@Internal
@FunctionalInterface
public interface StageImportDestinationBaseReader {
    long currentBase(TableControlRecord target, String tenant);
}
