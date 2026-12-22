package org.pangrova.connector.api.compaction;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Optional;

/**
 * Exact format-verified publication counts retained in the original maintenance terminal receipt.
 * These counts do not measure staging work and do not establish permission to publish or retire data.
 * An acknowledgement's replay flag is deliberately not persisted as a property of the publication.
 */
@Experimental
public record CompactionPublicationMetrics(long inputFilesReplaced, long outputFilesPublished) {
    private static final String SCHEMA = "compaction_publication_metrics_version";
    private static final String REPLACED = "compaction_publication_input_files";
    private static final String PUBLISHED = "compaction_publication_output_files";
    private static final String VERSION = "1";

    public CompactionPublicationMetrics {
        if (inputFilesReplaced < 0 || outputFilesPublished < 0) {
            throw new IllegalArgumentException("Compaction publication counts must be nonnegative");
        }
    }

    /** The format persists this evidence atomically with its accepted terminal maintenance result. */
    public Map<String, String> details() {
        return Map.of(SCHEMA, VERSION, REPLACED, Long.toString(inputFilesReplaced),
                PUBLISHED, Long.toString(outputFilesPublished));
    }

    /**
     * Decodes the atomically retained publication counts; absent evidence stays unknown.
     * @param details original terminal maintenance details
     * @return exact counts when the complete supported evidence is present
     */
    public static Optional<CompactionPublicationMetrics> fromDetails(Map<String, String> details) {
        if (!details.containsKey(SCHEMA) && !details.containsKey(REPLACED) && !details.containsKey(PUBLISHED)) {
            return Optional.empty();
        }
        if (!VERSION.equals(details.get(SCHEMA)) || !details.containsKey(REPLACED)
                || !details.containsKey(PUBLISHED)) {
            throw new IllegalArgumentException("Incomplete compaction publication metrics");
        }
        return Optional.of(new CompactionPublicationMetrics(Long.parseLong(details.get(REPLACED)),
                Long.parseLong(details.get(PUBLISHED))));
    }

    public static CompactionPublicationMetrics acknowledged(CompactionMaintenance.Publication result) {
        return new CompactionPublicationMetrics(result.inputFilesReplaced(), result.outputFilesPublished());
    }
}
