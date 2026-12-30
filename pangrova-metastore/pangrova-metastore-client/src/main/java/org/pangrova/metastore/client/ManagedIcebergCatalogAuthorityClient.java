package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.SourcePublicationAuthorityClient.OriginalCall;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.ManagedIcebergCatalogObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergProperty;
import org.pangrova.protocol.meta.v1.ManagedIcebergTableObservation;
import org.pangrova.protocol.meta.v1.ManagedIcebergVisibleNamespaces;
import org.pangrova.protocol.meta.v1.ManagedIcebergVisibleTables;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogRequest;
import org.pangrova.protocol.meta.v1.ReadManagedIcebergCatalogResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceAuthorityServiceGrpc;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable;

import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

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
    private static final int MAX_LIST_RECORDS = 1024;
    // Wire invariants of VisibleNames. The catalog SDK does not depend on the SQL materialization API.
    private static final String MATERIALIZATIONS = "__pangrova_materializations";
    private static final Pattern INTERNAL_TABLE = Pattern.compile("__pg_(mat|dt)_", Pattern.CASE_INSENSITIVE);
    private static final long BYTE_MASK_LONG = 0xffL;
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final MethodDescriptor<ReadManagedIcebergCatalogRequest, ReadManagedIcebergCatalogResponse> READ =
            MetaWireCodec.boundedResponse(SourceAuthorityServiceGrpc.getReadManagedIcebergCatalogMethod(),
                    ReadManagedIcebergCatalogResponse.parser(), MAX_READ_FRAME);

    private final Channel channel;
    private final ReadRoute route;
    private final SourcePublicationAuthorityClient publication;
    private final String coordinatorCertificateSha256;

    ManagedIcebergCatalogAuthorityClient(Channel channel, MetaRoute route,
                                         String coordinatorCertificateSha256) {
        this.channel = Objects.requireNonNull(channel, "channel");
        this.route = MetaWireCodec.encodeRoute(route);
        if (!SOURCE_SCOPE.equals(this.route.getScopeId())) {
            throw new IllegalArgumentException("Wrong source scope");
        }
        this.publication = new SourcePublicationAuthorityClient(channel, route);
        if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(coordinatorCertificateSha256)) {
            throw new IllegalArgumentException("Invalid Coordinator certificate binding");
        }
        this.coordinatorCertificateSha256 = coordinatorCertificateSha256;
    }

    /** Reads the exact SDK head with its field policy from this same authenticated source route. */
    public IcebergInputReader inputs() {
        return new IcebergInputReader(channel, route, coordinatorCertificateSha256);
    }

    public sealed interface ReadResult permits Observation, ReadUnavailable {}

    public record Observation(ManagedObservation value, Instant expiresAt) implements ReadResult {}

    public sealed interface VisibleNamespacesResult permits VisibleNamespaces, ReadUnavailable {}

    /** Names visible at the requested ACL revision, without any namespace properties or table locations. */
    public record VisibleNamespaces(List<String> names, Instant expiresAt) implements VisibleNamespacesResult {
        public VisibleNamespaces {
            names = List.copyOf(names);
            Objects.requireNonNull(expiresAt, "expiresAt");
        }
    }

    public sealed interface VisibleTablesResult permits VisibleTables, ReadUnavailable {}

    /** SQL-visible table names in the selected namespace, without storage or table identity fields. */
    public record VisibleTables(List<String> names, Instant expiresAt) implements VisibleTablesResult {
        public VisibleTables {
            names = List.copyOf(names);
            Objects.requireNonNull(expiresAt, "expiresAt");
        }
    }

    public record ReadUnavailable(SourceAuthorityUnavailable.Reason reason)
            implements ReadResult, VisibleNamespacesResult, VisibleTablesResult {}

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
            ManagedIcebergCatalogIntentCodec.validateProperties(properties);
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
            if (previousMetadataLocation != null) {
                requireLocation(previousMetadataLocation);
                if (previousMetadataLocation.equals(metadataLocation)) throw invalid("Unchanged table pointer");
            }
            if (formatVersion < 1 || formatVersion > 3 || headRevision <= 0) {
                throw invalid("table pointer bounds");
            }
        }
    }

    public sealed interface MutationOutcome permits Committed, Conflict, Denied, Unavailable {}

    public record Committed(Receipt receipt) implements MutationOutcome {}

    public record Conflict(String detail) implements MutationOutcome {}

    public record Denied(String detail) implements MutationOutcome {}

    /** A failed status read leaves the original in doubt and cannot authorize cleanup or replay. */
    public record Unavailable(SourceAuthorityUnavailable.Reason reason, String detail, boolean mayHaveCommitted)
            implements MutationOutcome {
        public Unavailable(SourceAuthorityUnavailable.Reason reason, String detail) {
            this(reason, detail, false);
        }

        private static Unavailable unconfirmed(SourceAuthorityUnavailable.Reason reason, String detail) {
            return new Unavailable(reason, detail, true);
        }
    }

    public record Receipt(long namespaceRevision, long headRevision, String metadataLocation) {
        public Receipt {
            if (!ManagedIcebergCatalogIntentCodec.validReceiptRevisions(namespaceRevision, headRevision)) {
                throw invalid("Invalid managed Iceberg receipt revisions");
            }
            String checked = metadataLocation == null || metadataLocation.isEmpty() ? null : metadataLocation;
            if (checked != null) requireLocation(checked);
            metadataLocation = checked;
        }
    }

    /** A single real original, not a latest-pointer lookup or permission to issue a storage GET. */
    public RetainedIcebergOriginalRead retainedOriginal(String tenant,String principal,String catalog,String incarnation,
            long catalogRevision,String namespace,String table,UUID tableUuid,long headRevision,long snapshot,long authorizationRevision,
            Instant end,MetaCallDeadline workflow){
        var request=readRequest(tenant,principal,catalog,incarnation,catalogRevision,end,workflow);
        var selection=RetainedIcebergOriginalRead.selection(namespace,table,tableUuid,incarnation,catalogRevision,headRevision,snapshot,authorizationRevision);
        var result=MetaClient.unary(channel,READ,request.setRetainedIcebergOriginal(selection).build(),MAX_REQUEST_FRAME,workflow);
        if(result.hasUnavailable())throw Status.FAILED_PRECONDITION.withDescription("Retained Iceberg original unavailable: "+
                SourceAuthorityChecks.requireReason(result.getUnavailable())).asRuntimeException();
        var expires=ManagedCatalogObservation.requireRetained(route,result,catalog,incarnation,catalogRevision,end);
        workflow.limit(expires);
        var v=RetainedIcebergOriginalRead.decode(route.getScopeId(),selection,result.getObservation().getRetainedIcebergOriginal(),expires);
        workflow.requireLive();return v;
    }

    /** One selected-cut bounded read bound to the exact catalog incarnation and revision. */
    public ReadResult read(String tenant, String principal, String catalog, String catalogIncarnation,
                           long catalogRevision, Query query,
                           Instant absoluteDeadline, MetaCallDeadline workflow) {
        Objects.requireNonNull(query, "query");
        var builder = readRequest(tenant, principal, catalog, catalogIncarnation, catalogRevision,
                absoluteDeadline, workflow);
        select(builder, query);
        var response = MetaClient.unary(channel, READ, builder.build(), MAX_REQUEST_FRAME, workflow);
        if (response.hasUnavailable()) return unavailableRead(response.getUnavailable());
        Instant expires = requireObservation(response, catalog, catalogIncarnation, catalogRevision, absoluteDeadline);
        var value = response.getObservation();
        if (value.hasVisibleNamespaces() || value.hasVisibleTables() || !shapeMatches(query, value)) {
            throw invalid("Managed Iceberg catalog observation purpose mismatch");
        }
        try {
            var decoded = decode(value);
            workflow.limit(expires);
            return new Observation(decoded, expires);
        } catch (IllegalArgumentException malformed) {
            throw Status.DATA_LOSS.withDescription("Malformed managed Iceberg catalog observation")
                    .withCause(malformed).asRuntimeException();
        }
    }

    /** Execute the registered bounded namespace list on this already selected catalog reader. */
    public VisibleNamespacesResult readList(MetadataCatalogListRequest.NamespaceNames request,
            Instant deadline, MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).readOn(this, deadline, workflow);
    }

    /** Execute the registered bounded table list on this already selected catalog reader. */
    public VisibleTablesResult readList(MetadataCatalogListRequest.TableNames request,
            Instant deadline, MetaCallDeadline workflow) {
        return Objects.requireNonNull(request).readOn(this, deadline, workflow);
    }

    /** Read only SQL-visible namespace names at the caller's exact catalog and authorization revisions. */
    VisibleNamespacesResult visibleNamespaces(String tenant, String principal, String catalog,
            String incarnation, long catalogRevision, long authorizationRevision,
            Instant deadline, MetaCallDeadline workflow) {
        if (authorizationRevision <= 0) throw new IllegalArgumentException("Invalid authorization revision");
        var request = readRequest(tenant, principal, catalog, incarnation, catalogRevision, deadline, workflow)
                .setVisibleNamespaces(ManagedIcebergVisibleNamespaces.newBuilder()
                        .setAuthorizationRevision(authorizationRevision)).build();
        var response = MetaClient.unary(channel, READ, request, MAX_REQUEST_FRAME, workflow);
        if (response.hasUnavailable()) return unavailableRead(response.getUnavailable());
        Instant expires = requireObservation(response, catalog, incarnation, catalogRevision, deadline);
        var value = response.getObservation();
        var visible = value.getVisibleNamespaces();
        if (!value.hasVisibleNamespaces() || value.hasVisibleTables() || !visible.hasAuthorizationRevision()) {
            throw invalid("Invalid managed Iceberg namespace projection");
        }
        requireProjection(value, authorizationRevision, visible.getAuthorizationRevision(), visible.getNamesList());
        var selected = new VisibleNamespaces(visible.getNamesList(), expires);
        workflow.limit(expires);
        return selected;
    }

    /** Read SQL names only. An absent namespace is never an authorized empty roster. */
    VisibleTablesResult visibleTables(String tenant, String principal, String catalog, String namespace,
            String incarnation, long catalogRevision, long authorizationRevision,
            Instant deadline, MetaCallDeadline workflow) {
        if (authorizationRevision <= 0) throw new IllegalArgumentException("Invalid authorization revision");
        if (!ManagedIcebergCatalogIntentCodec.validIdentifier(namespace) || MATERIALIZATIONS.equals(namespace)) {
            throw new IllegalArgumentException("Invalid SQL namespace");
        }
        var request = readRequest(tenant, principal, catalog, incarnation, catalogRevision, deadline, workflow)
                .setVisibleTables(ManagedIcebergVisibleTables.newBuilder().setNamespace(namespace)
                        .setAuthorizationRevision(authorizationRevision)).build();
        var response = MetaClient.unary(channel, READ, request, MAX_REQUEST_FRAME, workflow);
        if (response.hasUnavailable()) return unavailableRead(response.getUnavailable());
        Instant expires = requireObservation(response, catalog, incarnation, catalogRevision, deadline);
        var value = response.getObservation();
        var visible = value.getVisibleTables();
        if (!value.hasVisibleTables() || value.hasVisibleNamespaces() || !visible.hasAuthorizationRevision()
                || !namespace.equals(visible.getNamespace())) {
            throw invalid("Invalid managed Iceberg table projection");
        }
        requireProjection(value, authorizationRevision, visible.getAuthorizationRevision(), visible.getNamesList());
        var selected = new VisibleTables(visible.getNamesList(), expires);
        workflow.limit(expires);
        return selected;
    }

    private static void requireProjection(ManagedIcebergCatalogObservation value, long authorizationRevision,
            long observedRevision, List<String> names) {
        if (!value.getPresent() || value.getNamespacesCount() != 0 || value.getTablesCount() != 0
                || observedRevision != authorizationRevision || names.size() > MAX_LIST_RECORDS) {
            throw invalid("Invalid managed Iceberg name projection");
        }
        String previous = null;
        for (String name : names) {
            requireNameOrder(previous, name);
            if (value.hasVisibleNamespaces()
                    ? MATERIALIZATIONS.equals(name) : INTERNAL_TABLE.matcher(name).lookingAt()) {
                throw invalid("Reserved managed Iceberg name");
            }
            previous = name;
        }
    }

    private Instant requireObservation(ReadManagedIcebergCatalogResponse response, String catalog,
            String incarnation, long catalogRevision, Instant deadline) {
        var expires = ManagedCatalogObservation.require(route, response, catalog, incarnation,
                catalogRevision, deadline);
        if (response.getObservation().hasPaimonSchema() || response.getObservation().hasOrdinaryIcebergAppend() || response.getObservation().hasOrdinaryIcebergPreparation() || response.getObservation().hasOrdinaryNativeOriginal()) throw invalid("Unexpected Paimon schema projection");
        return expires;
    }

    private ReadManagedIcebergCatalogRequest.Builder readRequest(String tenant, String principal, String catalog,
            String catalogIncarnation, long catalogRevision, Instant deadline, MetaCallDeadline workflow) {
        requireIdentifier(tenant, "tenant");
        requireIdentifier(principal, "principal");
        requireIdentifier(catalog, "catalog");
        requireIdentifier(catalogIncarnation, "catalog incarnation");
        if (catalogRevision <= 0) throw new IllegalArgumentException("Invalid managed Iceberg catalog revision");
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(workflow, "workflow");
        workflow.limit(deadline);
        return ReadManagedIcebergCatalogRequest.newBuilder().setRoute(route)
                .setTenant(tenant).setPrincipal(principal).setCatalog(catalog)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline));
    }

    private static void select(ReadManagedIcebergCatalogRequest.Builder builder, Query query) {
        if (query instanceof ListNamespaces) {
            builder.setListNamespaces(org.pangrova.protocol.meta.v1.ManagedIcebergListNamespaces.getDefaultInstance());
        } else if (query instanceof NamespaceName value) {
            builder.setNamespace(org.pangrova.protocol.meta.v1.ManagedIcebergNamespaceQuery.newBuilder()
                    .setNamespace(value.namespace()).build());
        } else if (query instanceof ListTables value) {
            builder.setListTables(org.pangrova.protocol.meta.v1.ManagedIcebergListTables.newBuilder()
                    .setNamespace(value.namespace()).build());
        } else if (query instanceof TableById id) {
            builder.setTableById(org.pangrova.protocol.meta.v1.ManagedIcebergTableByIdQuery.newBuilder()
                    .setTableUuid(id.bytes()).build());
        } else if (query instanceof LoadTable value) {
            builder.setTable(org.pangrova.protocol.meta.v1.ManagedIcebergTableQuery.newBuilder()
                    .setNamespace(value.namespace()).setTable(value.table()).build());
        } else {
            throw new IllegalArgumentException("Unsupported managed Iceberg catalog read query");
        }
    }

    public sealed interface Query permits ListNamespaces, NamespaceName, ListTables, LoadTable, TableById {}

    public record ListNamespaces() implements Query {}

    public record NamespaceName(String namespace) implements Query {
        public NamespaceName { requireIdentifier(namespace, "namespace"); }
    }

    public record ListTables(String namespace) implements Query {
        public ListTables { requireIdentifier(namespace, "namespace"); }
    }

    public record TableById(UUID tableUuid) implements Query {
        public TableById {
            if (tableUuid == null || tableUuid.equals(new UUID(0, 0))) {
                throw new IllegalArgumentException("Invalid managed Iceberg table UUID");
            }
        }

        private ByteString bytes() {
            return ByteString.copyFrom(java.nio.ByteBuffer.allocate(16)
                    .putLong(tableUuid.getMostSignificantBits()).putLong(tableUuid.getLeastSignificantBits()).array());
        }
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
        return mutate(intent, newOperation(), absoluteDeadline, workflow);
    }

    /** Allocate once, before dispatch. A status read must retain this exact operation. */
    public static ByteString newOperation() {
        byte[] operation = new byte[32];
        RANDOM.nextBytes(operation);
        return ByteString.copyFrom(operation);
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
        var dispatched = new AtomicBoolean();
        try {
            result = publication.mutate(original, workflow, () -> dispatched.set(true));
        } catch (StatusRuntimeException failure) {
            if (dispatched.get() && SourceAuthorityChecks.unknownAck(failure.getStatus().getCode())) {
                return reconcileUnknown(original, workflow);
            }
            throw failure;
        }
        if (result instanceof SourcePublicationAuthorityClient.Known known) {
            return committed(known.receipt());
        }
        if (result instanceof SourcePublicationAuthorityClient.Unavailable unavailable) {
            // The server can also lose its reply after submitting to Raft.
            return switch (unavailable.reason()) {
                case DEADLINE, UNAVAILABLE -> reconcileUnknown(original, workflow);
                default -> unavailable(unavailable.reason());
            };
        }
        throw invalid("Unexpected managed Iceberg mutation entry result");
    }

    private MutationOutcome reconcileUnknown(OriginalCall original, MetaCallDeadline workflow) {
        if (Thread.currentThread().isInterrupted() || Context.current().isCancelled()) {
            return Unavailable.unconfirmed(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                    "Managed Iceberg caller cancelled after mutation dispatch");
        }
        // A status read can only spend what remains of this invocation.
        // Preserve both the original clock sample and any narrower caller cap.
        SourcePublicationAuthorityClient.Resolution result;
        try {
            var statusDeadline = SourceAuthorityChecks.statusDeadline(original.originalDeadline(), workflow);
            result = publication.resolve(original, statusDeadline, workflow);
        } catch (StatusRuntimeException failure) {
            var code = failure.getStatus().getCode();
            if (code == Status.Code.DATA_LOSS) throw failure;
            var reason = switch (code) {
                case DEADLINE_EXCEEDED -> SourceAuthorityUnavailable.Reason.DEADLINE;
                case UNAUTHENTICATED, PERMISSION_DENIED -> SourceAuthorityUnavailable.Reason.PERMISSION_DENIED;
                default -> SourceAuthorityUnavailable.Reason.UNAVAILABLE;
            };
            return Unavailable.unconfirmed(reason, "Managed Iceberg mutation status read failed: " + code);
        }
        if (result instanceof SourcePublicationAuthorityClient.Known known) {
            return committed(known.receipt());
        }
        if (result instanceof SourcePublicationAuthorityClient.Missing) {
            // The read only establishes absence at that applied prefix. The
            // original proposal can still complete after this observation.
            return Unavailable.unconfirmed(SourceAuthorityUnavailable.Reason.UNAVAILABLE,
                    "Managed Iceberg mutation receipt absent at the observed revision");
        }
        var unavailable = (SourcePublicationAuthorityClient.Unavailable) result;
        return Unavailable.unconfirmed(unavailable.reason(), "Managed Iceberg mutation status unavailable: "
                + unavailable.reason());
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

    private static ReadUnavailable unavailableRead(SourceAuthorityUnavailable value) {
        var reason = value.getReason();
        if (reason == SourceAuthorityUnavailable.Reason.REASON_UNSPECIFIED
                || reason == SourceAuthorityUnavailable.Reason.UNRECOGNIZED) {
            throw invalid("Unknown managed Iceberg catalog read rejection");
        }
        return new ReadUnavailable(reason);
    }

    private static boolean shapeMatches(Query query, ManagedIcebergCatalogObservation value) {
        if (query instanceof ListNamespaces) {
            return value.getPresent() && value.getTablesCount() == 0;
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
            return value.getTablesList().stream().allMatch(table -> table.getNamespace().equals(tables.namespace()));
        }
        if (query instanceof TableById id) {
            if (value.getNamespacesCount() != 0) return false;
            if (!value.getPresent()) return value.getTablesCount() == 0;
            return value.getTablesCount() == 1 && value.getTables(0).getTableUuid().equals(id.bytes());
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

    private static void requireNameOrder(String previous, String name) {
        requireIdentifier(name, "name");
        if (previous != null && Arrays.compareUnsigned(previous.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                name.getBytes(java.nio.charset.StandardCharsets.UTF_8)) >= 0) {
            throw invalid("Noncanonical managed Iceberg name roster");
        }
    }

    private static ManagedObservation decode(ManagedIcebergCatalogObservation value) {
        if (value.getNamespacesCount() + value.getTablesCount() > MAX_LIST_RECORDS) {
            throw invalid("Oversized managed Iceberg catalog roster");
        }
        List<Namespace> namespaces = new ArrayList<>(value.getNamespacesCount());
        String previous = null;
        for (ManagedIcebergNamespaceObservation item : value.getNamespacesList()) {
            requireNameOrder(previous, item.getNamespace());
            previous = item.getNamespace();
            var properties = decodeProperties(item);
            namespaces.add(new Namespace(item.getNamespace(), properties, item.getRevision()));
        }
        return new ManagedObservation(value.getPresent(), namespaces, decodeTables(value));
    }

    private static Map<String, String> decodeProperties(ManagedIcebergNamespaceObservation item) {
        if (item.getPropertiesCount() > ManagedIcebergCatalogIntentCodec.MAX_PROPERTIES) {
            throw invalid("Oversized namespace property roster");
        }
        Map<String, String> properties = new LinkedHashMap<>();
        String previousKey = null;
        for (ManagedIcebergProperty property : item.getPropertiesList()) {
            if (previousKey != null && Arrays.compareUnsigned(
                    previousKey.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    property.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8)) >= 0) {
                throw invalid("Noncanonical namespace property roster");
            }
            previousKey = property.getKey();
            properties.put(property.getKey(), property.getValue());
        }
        return properties;
    }

    private static List<Table> decodeTables(ManagedIcebergCatalogObservation value) {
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
                    ? item.getPreviousMetadataLocation() : null;
            tables.add(new Table(item.getNamespace(), item.getTable(), uuid, item.getLocation(),
                    item.getMetadataLocation(), previousLocation, item.getFormatVersion(),
                    item.getHeadRevision()));
        }
        return tables;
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
        if (!ManagedIcebergCatalogIntentCodec.validIdentifier(value)) {
            throw invalid("Invalid managed Iceberg catalog " + name);
        }
    }

    private static void requireLocation(String value) {
        if (!ManagedIcebergCatalogIntentCodec.validLocation(value)) {
            throw invalid("Invalid managed Iceberg catalog location");
        }
    }

    private static RuntimeException invalid(String message) {
        return Status.DATA_LOSS.withDescription(message).asRuntimeException();
    }
}
