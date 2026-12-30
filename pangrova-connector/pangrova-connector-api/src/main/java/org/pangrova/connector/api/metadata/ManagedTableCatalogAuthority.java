package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;
import java.util.Map;

/**
 * Catalog-owner port for a managed native table catalog whose current table
 * pointer and namespace bindings are authoritative in Meta. Native format
 * metadata, manifests, snapshots, statistics and data stay with the format
 * SDK and object store; this port stores only bounded names and the current
 * metadata-location pointer plus a small commit receipt.
 *
 * <p>The port is present only in the catalog-owner process and only for a
 * catalog whose verified Meta descriptor explicitly selects internal Meta
 * managed authority. External SDK/REST catalogs keep their own authority.</p>
 */
@Experimental
public interface ManagedTableCatalogAuthority {

    /** Only the issuing authority can bind evidence to the original distributed write. */
    interface Publication {
        void requireCommit(org.pangrova.connector.api.commit.DistributedWriteCommitContext context);
    }

    /** Foreground SQL owner for native empty metadata whose bytes must have an original provider ACK. */
    interface OriginalCreate {
        boolean requiresOrdinaryOrigin(Actor actor, String namespace, String table, String root, int formatVersion);

        Receipt createOrdinaryTable(Actor actor, String namespace, String table, String tableUuid,
                                    String root, String metadataUri, byte[] sdkBytes, java.util.Map<Integer, String> sdkFields);
    }

    /** Authenticated session tenant/principal asserted by the catalog-owner process. */
    record Actor(String tenant, String principal, Publication publication) {
        public Actor(String tenant, String principal) {
            this(tenant, principal, null);
        }

        public Actor {
            requireText(tenant, "tenant");
            requireText(principal, "principal");
        }
    }

    /** One bounded namespace binding. */
    record Namespace(String namespace, Map<String, String> properties, long revision) {
        public Namespace {
            requireText(namespace, "namespace");
            properties = Map.copyOf(properties);
            if (revision <= 0) {
                throw new IllegalArgumentException("Managed catalog namespace revision must be positive");
            }
        }
    }

    /** One bounded current/previous metadata-location pointer; never metadata bodies. */
    record Table(String namespace, String table, String tableUuid, String location,
                 String metadataLocation, String previousMetadataLocation,
                 int formatVersion, long headRevision) {
        public Table {
            requireText(namespace, "namespace");
            requireText(table, "table");
            requireText(tableUuid, "tableUuid");
            requireText(location, "location");
            requireText(metadataLocation, "metadataLocation");
            if (previousMetadataLocation != null) {
                requireText(previousMetadataLocation, "previousMetadataLocation");
            }
            if (formatVersion < 1 || formatVersion > 3 || headRevision <= 0) {
                throw new IllegalArgumentException("Invalid managed catalog table pointer bounds");
            }
        }
    }

    /** Complete bounded observation for one read purpose. */
    record Observation(boolean present, List<Namespace> namespaces, List<Table> tables) {
        public Observation {
            namespaces = List.copyOf(namespaces);
            tables = List.copyOf(tables);
            if (namespaces.size() > 1024 || tables.size() > 1024) {
                throw new IllegalArgumentException("Managed catalog observation exceeds its bound");
            }
        }
    }

    enum Outcome {
        APPLIED, CONFLICT, DENIED, UNAVAILABLE,
        /** The original mutation may have committed. Preserve its files and do not replay it. */
        UNKNOWN
    }

    /** Result of one bounded pointer/binding mutation. */
    record Receipt(Outcome outcome, long namespaceRevision, long headRevision,
                   String metadataLocation, String detail) {
        public Receipt {
            if (outcome == null) {
                throw new IllegalArgumentException("Managed catalog mutation outcome is required");
            }
            if (outcome == Outcome.APPLIED && (namespaceRevision <= 0 || headRevision < 0)) {
                throw new IllegalArgumentException("Applied managed catalog receipt is incomplete");
            }
            if (metadataLocation != null && metadataLocation.isEmpty()) {
                throw new IllegalArgumentException("Managed catalog receipt location must be absent, not empty");
            }
        }
        public static Receipt conflict(String detail) {
            return new Receipt(Outcome.CONFLICT, 0, 0, null, detail);
        }
        public static Receipt denied(String detail) {
            return new Receipt(Outcome.DENIED, 0, 0, null, detail);
        }
        public static Receipt unavailable(String detail) {
            return new Receipt(Outcome.UNAVAILABLE, 0, 0, null, detail);
        }
        public static Receipt unknown(String detail) {
            return new Receipt(Outcome.UNKNOWN, 0, 0, null, detail);
        }
    }

    Observation listNamespaces(Actor actor);

    Observation namespace(Actor actor, String namespace);

    Observation listTables(Actor actor, String namespace);

    Observation table(Actor actor, String namespace, String table);

    Receipt createNamespace(Actor actor, String namespace, Map<String, String> properties);

    Receipt alterNamespace(Actor actor, String namespace, long expectedRevision,
                           Map<String, String> updates, List<String> removals);

    Receipt dropNamespace(Actor actor, String namespace, long expectedRevision);

    Receipt createTable(Actor actor, String namespace, String table, String tableUuid,
                        String location, String metadataLocation, int formatVersion);

    Receipt commitTable(Actor actor, String namespace, String table, String tableUuid,
                        long expectedHeadRevision, String expectedMetadataLocation,
                        int formatVersion, String nextMetadataLocation);

    Receipt renameTable(Actor actor, String namespace, String table, String tableUuid, long expectedHeadRevision,
                        String expectedMetadataLocation, String newNamespace, String newTable);

    Receipt dropTable(Actor actor, String namespace, String table, String tableUuid, long expectedHeadRevision,
                      String expectedMetadataLocation);

    private static void requireText(String value, String name) {
        if (value == null || value.isEmpty() || value.isBlank() || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Invalid managed catalog " + name);
        }
    }
}
