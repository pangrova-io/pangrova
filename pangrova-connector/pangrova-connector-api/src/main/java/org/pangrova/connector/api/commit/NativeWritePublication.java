package org.pangrova.connector.api.commit;

import org.pangrova.connector.api.write.CommittedWrite;

import java.util.Objects;

/**
 * The exact publication a durable write consumer needs: the catalog evidence, and the rows that evidence
 * carries.
 *
 * <p>The two are reported together because a journal consumer confirms the publication before it may be
 * retired, and the query's row counts come from the same published files. Returning them as one value keeps a
 * replay that proves publication from ever answering with a row count that belongs to a different commit.</p>
 */
public record NativeWritePublication(NativeWriteFinalization finalization, CommittedWrite committed) {

    public NativeWritePublication {
        Objects.requireNonNull(finalization, "finalization must not be null");
        Objects.requireNonNull(committed, "committed write evidence must not be null");
    }
}
