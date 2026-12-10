package org.pangrova.connector.api.write;

/**
 * The row evidence a distributed write commit publishes.
 *
 * <p>The two counts are deliberately separate. {@code rowsWritten} is the number of rows the commit physically
 * published, which a connector reads back from the files it just added. {@code affectedRows} is the number of
 * rows the statement changed, and a connector may only report it when its own publication shape proves that the
 * two are the same. An append publishes exactly the rows the statement supplied, so it proves both. A rewrite
 * (copy-on-write delete, update, merge, or overwrite) publishes survivors and rebuilt rows, so the same file
 * counts say nothing about how many rows left the table; those commits report {@code null} affected rows rather
 * than a number that would be wrong whenever a filter matched fewer rows than the rewrite touched.</p>
 *
 * <p>Counts are taken from the commit rather than summed from per-task reports: task-level totals double-count
 * under speculation, and a replayed or abandoned attempt's rows never entered the published files. A count the
 * connector cannot read from its published files is {@code null}, which the engine reports as absent. Zero is a
 * proven measurement and is never used as a stand-in for "unknown".</p>
 *
 * @param rowsWritten rows the published files carry, or {@code null} when the connector cannot count them
 * @param affectedRows rows the statement changed, or {@code null} when the publication shape cannot prove it
 */
public record CommittedWrite(Long rowsWritten, Long affectedRows) {

    public CommittedWrite {
        if (rowsWritten != null && rowsWritten < 0) {
            throw new IllegalArgumentException("Committed write cannot publish a negative row count");
        }
        if (affectedRows != null && affectedRows < 0) {
            throw new IllegalArgumentException("Committed write cannot prove a negative affected row count");
        }
    }

    /** An append-shaped commit: every published row is a row the statement added. */
    public static CommittedWrite append(long rowsWritten) {
        return new CommittedWrite(rowsWritten, rowsWritten);
    }

    /** A rewrite commit: published rows are survivors or rebuilt rows, not an affected count. */
    public static CommittedWrite rewrite(long rowsWritten) {
        return new CommittedWrite(rowsWritten, null);
    }

    /** A commit whose published rows this connector cannot count. */
    public static CommittedWrite unproven() {
        return new CommittedWrite(null, null);
    }

    /** A commit shaped by the statement's own mode: an append proves affected rows, a rewrite does not. */
    public static CommittedWrite of(boolean append, long rowsWritten) {
        return append ? append(rowsWritten) : rewrite(rowsWritten);
    }
}
