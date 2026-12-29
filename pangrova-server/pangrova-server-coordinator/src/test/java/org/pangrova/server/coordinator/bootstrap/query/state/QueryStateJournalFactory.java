package org.pangrova.server.coordinator.bootstrap.query.state;

import javax.sql.DataSource;

import org.pangrova.common.lifecycle.ProcessIncarnationStore.Identity;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.api.state.StateJournalConfig;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

/**
 * Test fixture for the independent storage contracts. Creates a {@link QueryStateJournal}
 * based on {@link StateJournalConfig#type()}.
 *
 * <ul>
 *   <li>{@code "NONE"} → {@link InMemoryQueryStateJournal} (no persistence)</li>
 *   <li>{@code "JDBC"} → {@link JdbcQueryStateJournal} (PostgreSQL-backed)</li>
 * </ul>
 */
final class QueryStateJournalFactory {

    private QueryStateJournalFactory() {
        // utility class
    }

    /**
     * Creates a journal from the given config.
     *
     * @param config     journal configuration (required)
     * @param dataSource JDBC data source (required when type is "JDBC", may be null for "NONE")
     * @return the journal implementation matching the config type
     * @throws IllegalArgumentException if the type is unknown or JDBC is requested without a data source
     */
    public static QueryStateJournal create(StateJournalConfig config, DataSource dataSource) {
        return create(config, dataSource, null);
    }

    /** Creates a journal with the local ownership identity for Coordinator-hosted work. */
    public static QueryStateJournal create(StateJournalConfig config, DataSource dataSource, Identity processIdentity) {
        checkNotNull(config, "config must not be null");
        return switch (config.type()) {
            case "NONE" -> new InMemoryQueryStateJournal(config.maxResidentEvents());
            case "JDBC" -> {
                if (dataSource == null) {
                    throw new IllegalArgumentException(
                            "DataSource is required for JDBC state journal");
                }
                yield new JdbcQueryStateJournal(dataSource, config, processIdentity);
            }
            default -> throw new IllegalArgumentException(
                    "Unknown state journal type: " + config.type());
        };
    }
}
