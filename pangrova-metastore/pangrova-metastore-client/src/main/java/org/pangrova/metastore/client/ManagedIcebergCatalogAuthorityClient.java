package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.ClientCalls;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalCall;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.ManagedIcebergCatalogObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergProperty;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableObservation;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Bounded managed Iceberg catalog authority on the sole selected mTLS
 * SourceAuthority channel. Namespace/table bindings and one current/previous
 * metadata-location pointer are persisted in Meta; native metadata JSON,
 * manifests, snapshots and data remain in the format SDK/object store.
 */
@Internal
public final class ManagedIcebergCatalogAuthorityClient {
    private static final ByteString SOURCE_SCOPE =
            ByteString.copyFromUtf8("system/security-source-publication/v1");
    private static final int MAX_READ_FRAME = 4 * 1024 * 1024;
    private static final int MAX_REQUEST_FRAME = 16 * 1024;
    private static final int MAX_IDENTIFIER_BYTES = 256;
    private static final int MAX_LOCATION_BYTES = 4096;
    private static final int PRINTABLE_MIN = 0x20;
    private static final int PRINTABLE_MAX = 0x7e;
    private static final long BYTE_MASK_LONG = 0xffL;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final MethodDescriptor<ReadManagedIcebergCatalogRequest, ReadManagedIcebergCatalogResponse> READ =
            MetaWireCodec.strict(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                    ReadManagedIcebergCatalogResponse.parser(), MAX_READ_FRAME);

    private final Channel channel;
    private final ReadRoute route;
    private final SourcePublicationAuthorityClient publication;
    private final String coordinatorCertificateSha256;

    ManagedIcebergCatalogAuthorityClient(Channel channel, MetaRoute route,
                                         String coordinatorCertificateSha256) {
        this.channel = Objects.requireNonNull(channel, "channel");
        this.route = CurrentAnchorReplyCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Wrong source scope");
        }
        this.publication = new SourcePublicationAuthorityClient(channel, route);
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(coordinatorCertificateSha256)) {
            throw new IllegalArgumentException("Invalid Coordinator certificate binding");
        }
        this.coordinatorCertificateSha256 = coordinatorCertificateSha256;
    }

    public sealed interface ReadResult permits Observation, ReadUnavailable {}

    public record Observation(ManagedObservation value, Instant expiresAt) implements ReadResult {}

    public record ReadUnavailable(SourceAuthorityUnavailable.Reason reason) implements ReadResult {}

    /** Bounded observation returned by the server after cut/expiry verification. */
    public record ManagedObservation(boolean present, List<Namespace> namespaces, List<Table> tables) {
        public ManagedObservation {
            namespaces = List.copyOf(namespaces);
            tables = List.copyOf(tables);
        }
    }

    public record Namespace(String namespace, Map<String, String> properties, long revision) {
        public Namespace {
            requireIdentifier(namespace, "namespace");
            properties = Map.copyOf(properties);
            if (revision <= 0) throw invalid("namespace revision");
        }
    }

    public record Table(String namespace, String table, String tableUuid, String location,
                        String metadataLocation, String previousMetadataLocation,
                        int formatVersion, long headRevision) {
        public Table {
            requireIdentifier(namespace, "namespace");
            requireIdentifier(table, "table");
            requireIdentifier(tableUuid, "table UUID");
            requireLocation(location);
            requireLocation(metadataLocation);
            if (previousMetadataLocation != null) requireLocation(previousMetadataLocation);
            if (formatVersion < 1 || formatVersion > 3 || headRevision <= 0) {
                throw invalid("table pointer bounds");
            }
        }
    }

    public sealed interface MutationOutcome permits Committed, Conflict, Denied, Unavailable {}

    public record Committed(Receipt receipt) implements MutationOutcome {}

    public record Conflict(String detail) implements MutationOutcome {}

    public record Denied(String detail) implements MutationOutcome {}

    public record Unavailable(SourceAuthorityUnavailable.Reason reason, String detail)
            implements MutationOutcome {}

    public record Receipt(long namespaceRevision, long headRevision, String metadataLocation) {
        public Receipt {
            if (namespaceRevision <= 0) throw invalid("namespace revision");
            String checked = metadataLocation == null || metadataLocation.isEmpty() ? null : metadataLocation;
            if (checked != null) requireLocation(checked);
            metadataLocation = checked;
        }
    }

    /** One selected-cut bounded read bound to the exact catalog incarnation and revision. */
    public ReadResult read(String tenant, String principal, String catalog, String catalogIncarnation,
                           long catalogRevision, Query query,
                           Instant absoluteDeadline, MetaCallDeadline workflow) {
        requireIdentifier(tenant, "tenant");
        requireIdentifier(principal, "principal");
        requireIdentifier(catalog, "catalog");
        requireIdentifier(catalogIncarnation, "catalog incarnation");
        if (catalogRevision <= 0) throw new IllegalArgumentException("Invalid managed Iceberg catalog revision");
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(absoluteDeadline, "absoluteDeadline");
        Objects.requireNonNull(workflow, "workflow");
        workflow.limit(absoluteDeadline);
        var builder = ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                .setTenant(tenant).setPrincipal(principal).setCatalog(catalog)
                .setAbsoluteDeadline(instant(absoluteDeadline));
        if (query instanceof ListNamespaces) {
            builder.setListNamespaces(org.pangrova.protocol.meta.v1.ManagedIcebergListNamespaces.getDefaultInstance());
        } else if (query instanceof NamespaceName value) {
            builder.setNamespace(org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceQuery.newBuilder()
                    .setNamespace(value.namespace()).build());
        } else if (query instanceof ListTables value) {
            builder.setListTables(org.pangrova.protocol.meta.v1.ManagedIcebergListTables.newBuilder()
                    .setNamespace(value.namespace()).build());
        } else if (query instanceof LoadTable value) {
            builder.setTable(org.pangrova.protocol.meta.v1.ManagedIcebergTableQuery.newBuilder()
                    .setNamespace(value.namespace()).setTable(value.table()).build());
        } else {
            throw new IllegalArgumentException("Unsupported managed Iceberg catalog read query");
        }
        var request = builder.build();
        if (request.getSerializedSize() > MAX_REQUEST_FRAME) {
            throw new IllegalArgumentException("Managed Iceberg catalog read request exceeds bounded frame");
        }
        var response = ClientCalls.blockingUnaryCall(channel, READ,
                CallOptions.DEFAULT.withDeadlineAfter(workflow.remainingNanos(), TimeUnit.NANOSECONDS), request);
        workflow.requireLive();
        if (response.hasUnavailable()) return unavailableRead(response.getUnavailable());
        if (!response.hasObservation()) throw invalid("Missing managed Iceberg catalog observation");
        var value = response.getObservation();
        if (!value.hasRoute() || !value.hasApplied() || !value.hasObservedAt()
                || !value.hasObservationExpiresAt()) {
            throw invalid("Incomplete managed Iceberg catalog observation");
        }
        Instant observed = SourceAuthorityChecks.requireReadCut(route, value.getRoute(), value.getApplied(),
                value.getObservedAt(), absoluteDeadline);
        Instant expires = CurrentAnchorReplyCodec.decodeInstant(value.getObservationExpiresAt());
        if (!observed.isBefore(expires) || expires.isAfter(absoluteDeadline)
                || expires.isAfter(observed.plusSeconds(5)) || !Instant.now().isBefore(expires)) {
            throw invalid("Invalid managed Iceberg catalog observation lifetime");
        }
        try {
            if (!catalog.equals(value.getCatalog())
                    || !catalogIncarnation.equals(value.getCatalogIncarnation())
                    || value.getCatalogRevision() != catalogRevision
                    || !value.hasApplied()
                    || !shapeMatches(query, value)) {
                throw invalid("Managed Iceberg catalog observation identity or purpose mismatch");
            }
            var decoded = decode(value);
            workflow.limit(expires);
            return new Observation(decoded, expires);
        } catch (IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed managed Iceberg catalog observation")
                    .withCause(malformed).asRuntimeException();
        }
    }

    public sealed interface Query permits ListNamespaces, NamespaceName, ListTables, LoadTable {}

    public record ListNamespaces() implements Query {}

    public record NamespaceName(String namespace) implements Query {
        public NamespaceName { requireIdentifier(namespace, "namespace"); }
    }

    public record ListTables(String namespace) implements Query {
        public ListTables { requireIdentifier(namespace, "namespace"); }
    }

    public record LoadTable(String namespace, String table) implements Query {
        public LoadTable {
            requireIdentifier(namespace, "namespace");
            requireIdentifier(table, "table");
        }
    }

    /** Builds one exact intent bound to this authenticated Coordinator certificate and catalog incarnation. */
    public ManagedIcebergCatalogIntentCodec.Intent intent(
            String tenant, String principal, String catalog, String catalogIncarnation, long catalogRevision,
            ManagedIcebergCatalogIntentCodec.Action action) {
        return new ManagedIcebergCatalogIntentCodec.Intent(coordinatorCertificateSha256, tenant, principal,
                catalog, catalogIncarnation, catalogRevision, action);
    }

    /** Apply one bounded pointer/binding mutation with unknown-ACK reconciliation by original operation id. */
    public MutationOutcome mutate(ManagedIcebergCatalogIntentCodec.Intent intent,
                                  Instant absoluteDeadline, MetaCallDeadline workflow) {
        byte[] operation = new byte[32];
        RANDOM.nextBytes(operation);
        return mutate(intent, ByteString.copyFrom(operation), absoluteDeadline, workflow);
    }

    /** Applies one original operation id; unknown ACKs resolve the exact same original before returning. */
    public MutationOutcome mutate(ManagedIcebergCatalogIntentCodec.Intent intent, ByteString operation,
                                  Instant absoluteDeadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(absoluteDeadline, "absoluteDeadline");
        Objects.requireNonNull(workflow, "workflow");
        var original = publication.originalManagedIceberg(intent, operation, absoluteDeadline);
        SourcePublicationAuthorityClient.Mutation result;
        try {
            result = publication.mutate(original, workflow);
        } catch (StatusRuntimeException failure) {
            if (unknownAck(failure.getStatus().getCode()) && Instant.now().isBefore(absoluteDeadline)) {
                return reconcileUnknown(original, absoluteDeadline);
            }
            throw failure;
        }
        return outcome(original, result);
    }

    private MutationOutcome reconcileUnknown(OriginalCall original, Instant deadline) {
        var statusDeadline = Instant.now().plusSeconds(2).isBefore(deadline)
                ? Instant.now().plusSeconds(2) : deadline;
        var workflow = MetaCallDeadline.start(deadline, Duration.between(Instant.now(), deadline));
        SourcePublicationAuthorityClient.Resolution result;
        try {
            result = publication.resolve(original, statusDeadline, workflow);
        } catch (RuntimeException failure) {
            return new Unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                    "Unknown managed Iceberg mutation outcome could not be reconciled");
        }
        if (result instanceof SourcePublicationAuthorityClient.Known known) {
            return outcome(original, known);
        }
        if (result instanceof SourcePublicationAuthorityClient.Missing) {
            return new Unavailable(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                    "Original managed Iceberg mutation was not admitted");
        }
        var unavailable = (SourcePublicationAuthorityClient.Unavailable) result;
        return unavailable(unavailable.reason());
    }

    private MutationOutcome outcome(OriginalCall original, SourcePublicationAuthorityClient.Mutation result) {
        if (result instanceof SourcePublicationAuthorityClient.Known known) {
            return committed(known.receipt());
        }
        if (result instanceof SourcePublicationAuthorityClient.Unavailable unavailable) {
            return unavailable(unavailable.reason());
        }
        throw invalid("Unexpected managed Iceberg mutation entry result");
    }

    private MutationOutcome outcome(OriginalCall original, SourcePublicationAuthorityClient.Known known) {
        return committed(known.receipt());
    }

    private static MutationOutcome committed(SourceAuthorityMutationReceipt receipt) {
        if (!receipt.hasManagedIcebergCatalog()) throw invalid("Missing managed Iceberg catalog outcome");
        var value = receipt.getManagedIcebergCatalog();
        String location = value.getMetadataLocation().isEmpty() ? null : value.getMetadataLocation();
        return new Committed(new Receipt(value.getNamespaceRevision(), value.getHeadRevision(), location));
    }

    private static MutationOutcome unavailable(SourceAuthorityUnavailable.Reason reason) {
        return switch (reason) {
            case CONFLICT -> new Conflict("Managed Iceberg catalog pointer CAS conflict");
            case PERMISSION_DENIED, CLOCK_REGRESSION, STALE_ROUTE ->
                new Denied("Managed Iceberg catalog authority denied: " + reason);
            default -> new Unavailable(reason, "Managed Iceberg catalog authority unavailable: " + reason);
        };
    }

    private static ReadResult unavailableRead(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) {
            throw invalid("Unknown managed Iceberg catalog read rejection");
        }
        return new ReadUnavailable(reason);
    }

    private static boolean unknownAck(Status.Code code) {
        return switch (code) {
            case UNKNOWN, DEADLINE_EXCEEDED, UNAVAILABLE, ABORTED, CANCELLED, INTERNAL -> true;
            default -> false;
        };
    }

    private static boolean shapeMatches(Query query, ManagedIcebergCatalogObservation value) {
        if (query instanceof ListNamespaces) {
            return value.getTablesCount() == 0;
        }
        if (query instanceof NamespaceName name) {
            if (value.getTablesCount() != 0) return false;
            if (!value.getPresent()) return value.getNamespacesCount() == 0;
            return value.getNamespacesCount() == 1
                    && value.getNamespaces(0).getNamespace().equals(name.namespace());
        }
        if (query instanceof ListTables tables) {
            if (value.getNamespacesCount() != 0) return false;
            if (!value.getPresent()) return value.getTablesCount() == 0;
            for (ManagedIcebergTableObservation table : value.getTablesList()) {
                if (!table.getNamespace().equals(tables.namespace())) return false;
            }
            return true;
        }
        if (query instanceof LoadTable load) {
            if (value.getNamespacesCount() != 0) return false;
            if (!value.getPresent()) return value.getTablesCount() == 0;
            return value.getTablesCount() == 1
                    && value.getTables(0).getNamespace().equals(load.namespace())
                    && value.getTables(0).getTable().equals(load.table());
        }
        return false;
    }

    private static ManagedObservation decode(ManagedIcebergCatalogObservation value) {
        List<Namespace> namespaces = new ArrayList<>(value.getNamespacesCount());
        String previous = null;
        for (ManagedIcebergNamespaceObservation item : value.getNamespacesList()) {
            requireIdentifier(item.getNamespace(), "namespace");
            if (previous != null && Arrays.compareUnsigned(previous.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    item.getNamespace().getBytes(java.nio.charset.StandardCharsets.UTF_8)) >= 0) {
                throw invalid("Noncanonical namespace roster");
            }
            previous = item.getNamespace();
            Map<String, String> properties = new LinkedHashMap<>();
            String previousKey = null;
            for (ManagedIcebergProperty property : item.getPropertiesList()) {
                if (property.getKey().isEmpty() || property.getKey().isBlank()
                        || property.getValue().isEmpty() || property.getValue().isBlank()
                        || property.getKey().indexOf('\0') >= 0 || property.getValue().indexOf('\0') >= 0) {
                    throw invalid("Invalid managed Iceberg namespace property");
                }
                if (previousKey != null && Arrays.compareUnsigned(
                        previousKey.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        property.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8)) >= 0) {
                    throw invalid("Noncanonical namespace property roster");
                }
                previousKey = property.getKey();
                if (properties.put(property.getKey(), property.getValue()) != null) {
                    throw invalid("Duplicate namespace property");
                }
            }
            namespaces.add(new Namespace(item.getNamespace(), properties, item.getRevision()));
        }
        List<Table> tables = new ArrayList<>(value.getTablesCount());
        String previousTable = null;
        for (ManagedIcebergTableObservation item : value.getTablesList()) {
            requireIdentifier(item.getNamespace(), "namespace");
            requireIdentifier(item.getTable(), "table");
            if (item.getTableUuid().size() != 16) throw invalid("Invalid table UUID length");
            UUID parsed = uuid(item.getTableUuid());
            if (parsed.getMostSignificantBits() == 0 && parsed.getLeastSignificantBits() == 0) {
                throw invalid("Invalid zero table UUID");
            }
            String uuid = parsed.toString();
            String key = item.getNamespace() + '\0' + item.getTable();
            if (previousTable != null && Arrays.compareUnsigned(
                    previousTable.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    key.getBytes(java.nio.charset.StandardCharsets.UTF_8)) >= 0) {
                throw invalid("Noncanonical table roster");
            }
            previousTable = key;
            String previousLocation = item.hasPreviousMetadataLocation()
                    && !item.getPreviousMetadataLocation().isEmpty()
                    ? item.getPreviousMetadataLocation() : null;
            tables.add(new Table(item.getNamespace(), item.getTable(), uuid, item.getLocation(),
                    item.getMetadataLocation(), previousLocation, item.getFormatVersion(),
                    item.getHeadRevision()));
        }
        return new ManagedObservation(value.getPresent(), namespaces, tables);
    }

    private static UUID uuid(ByteString value) {
        byte[] raw = value.toByteArray();
        long most = 0;
        long least = 0;
        for (int i = 0; i < 8; i++) {
            most = most << 8 | raw[i] & BYTE_MASK_LONG;
            least = least << 8 | raw[i + 8] & BYTE_MASK_LONG;
        }
        return new UUID(most, least);
    }

    private static void requireIdentifier(String value, String name) {
        if (value == null || value.isEmpty() || value.isBlank()
                || value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_IDENTIFIER_BYTES
                || value.indexOf('\0') >= 0 || value.equals("*")
                || value.chars().anyMatch(c -> c < PRINTABLE_MIN || c > PRINTABLE_MAX)) {
            throw invalid("Invalid managed Iceberg catalog " + name);
        }
    }

    private static void requireLocation(String value) {
        if (value == null || value.isEmpty() || value.isBlank()
                || value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_LOCATION_BYTES
                || value.indexOf('\0') >= 0 || value.chars().anyMatch(c -> c < PRINTABLE_MIN || c > PRINTABLE_MAX)) {
            throw invalid("Invalid managed Iceberg catalog location");
        }
    }

    private static AnchorInstant instant(Instant value) {
        return AnchorInstant.newBuilder().setEpochSecond(value.getEpochSecond()).setNano(value.getNano()).build();
    }

    private static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
