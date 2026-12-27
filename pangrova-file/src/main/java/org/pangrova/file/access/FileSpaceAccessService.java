package org.pangrova.file.access;

import org.pangrova.file.api.access.FileAccessGrant;
import org.pangrova.file.api.access.FileStorageRoute;
import org.pangrova.file.api.access.StageObjectRetention;

import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.FileAccessSignature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.file.api.enums.FileOperation;
import org.pangrova.security.api.authorization.AuthorizationPublication;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.authorization.FileSpaceAccessControl;
import org.pangrova.security.api.authorization.StorageProfileAccessControl;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.file.api.profile.CurrentStorageProfile;
import org.pangrova.file.api.space.FileSpace;
import org.pangrova.file.api.space.FileSpaceLayout;
import org.pangrova.file.api.space.FileSpaceLookup;
import org.pangrova.file.api.enums.FileSpaceType;
import org.pangrova.filesystem.api.object.ObjectLocation;

/**
 * Authorizes one file operation and issues the signed, credential-free descriptor the
 * Worker needs to execute it.
 *
 * <p>The coordinator never handles file bytes: it resolves the space root, checks the
 * Volume or Stage privilege, binds the descriptor to a single operation and expiry, and
 * signs it with the internal shared secret. Storage credentials stay inside the Worker
 * secret boundary.</p>
 */
public final class FileSpaceAccessService {
    // Matches the bounded original inline external-media cohort; paged
    // publication checks only one smaller committed page at a time.
    private static final int MAX_RETENTION_STAGE_COHORT = 256;

    private final FileSpaceLookup spaces;
    private final CurrentStorageProfile profiles;
    private final FileSpaceAccessControl access;
    private final FileSpaceAccessContext context;
    private final ObjectMapper mapper = JsonMapperFactory.create();
    private final AtomicInteger nextWorker = new AtomicInteger();

    /** Creates the issuer over durable space/profile registries and the caller's privileges. */
    public FileSpaceAccessService(FileSpaceLookup spaces, CurrentStorageProfile profiles,
            FileSpaceAccessControl access, FileSpaceAccessContext context) {
        this.spaces = Objects.requireNonNull(spaces, "spaces must not be null");
        this.profiles = Objects.requireNonNull(profiles, "profiles must not be null");
        this.access = Objects.requireNonNull(access, "access must not be null");
        this.context = Objects.requireNonNull(context, "context must not be null");
    }

    /** Only publication and reusable coverage need a shared order with FILE mutations. */
    public void requirePublicationOrder(AuthorizationPublication order) {
        order.requireSameOrder(context.authority().authorizationPublication());
        order.requireSameOrder(spaces.authorizationPublication());
        order.requireSameOrder(profiles.authorizationPublication());
        order.requireSameOrder(access.authorizationPublication());
    }

    /**
     * Issues a signed descriptor for one operation on one path.
     *
     * @param kind      {@code volumes} or {@code stages}; the two are separate surfaces
     * @param operation one of head, list, read, write, or delete
     */
    public FileAccessGrant grant(UserIdentity user, String kind, String catalog, String schema,
            String name, String path, String operation) {
        return context.authority().read(() -> {
            FileOperation requested = FileOperation.parse(operation);
            if (requested == FileOperation.RETENTION_PROOF || requested == FileOperation.RETENTION_WINDOW) {
                throw new AccessDeniedException("Retention evidence requires its original Dataset publication");
            }
            Resolved resolved = resolve(user, kind, catalog, schema, name, path, requested);
            return issue(resolved, requested);
        });
    }

    private FileAccessGrant issue(Resolved resolved, FileOperation requested) {
        FileAccessGrant grant = resolved.grant();
        context.audit().granted(resolved.principal().principal(), tenantId(resolved.principal()),
                resolved.space(), grant.path(), requested, grant.expiresAtEpochMillis(), grant.workerUrl());
        return grant;
    }

    /** A selection stays bound to one Stage and profile even if the SQL name is reused. */
    public record StageSelection(FileAccessGrant grant, StageHeadScope scope) {}

    /** Captures the revision and the authorized HEAD or LIST grant under the same authority boundary. */
    public StageSelection selectStage(UserIdentity user, String catalog, String schema, String name,
            String path, boolean directory) {
        return context.authority().read(() -> {
            FileOperation operation = directory ? FileOperation.LIST : FileOperation.HEAD;
            Resolved resolved = resolve(user, "stages", catalog, schema, name,
                    directory ? path : requireObjectPath(path), operation);
            return new StageSelection(issue(resolved, operation), resolved.scope());
        });
    }

    /** Reauthorize one selected object before issuing any delete on the original storage revision. */
    public FileAccessGrant stageDelete(UserIdentity user, String catalog, String schema, String name,
            StageSelection selection, String path) {
        return context.authority().read(() -> {
            String selected = selection.grant().path();
            boolean matches = "head".equals(selection.grant().operation())
                    ? selected.equals(path) : selected.isEmpty() || path.startsWith(selected + "/");
            if (!matches || !requireObjectPath(path).equals(path)) {
                throw new AccessDeniedException("Object differs from the selected Stage path");
            }
            Resolved resolved = resolve(user, "stages", catalog, schema, name, path, FileOperation.DELETE);
            if (!resolved.scope().equals(selection.scope())) {
                throw new AccessDeniedException("Stage or storage profile changed during removal");
            }
            return issue(resolved, FileOperation.DELETE);
        });
    }

    /**
     * Captures authorization for a provider URL; issuance is recorded only after signing succeeds.
     *
     * <p>The grant is a plain {@code read} or {@code write} ticket so the Worker
     * applies the same operation check as any other transfer.</p>
     */
    UrlGrant urlGrant(UserIdentity user, String kind, String catalog,
            String schema, String name, String path, boolean read) {
        return context.authority().read(() -> {
            Resolved resolved = resolve(user, kind, catalog, schema, name, path,
                    read ? FileOperation.READ : FileOperation.WRITE);
            return new UrlGrant(resolved.grant(), resolved.space(), resolved.principal());
        });
    }

    void urlIssued(UrlGrant authorized, boolean read, long expiresAtEpochMillis) {
        context.audit().urlIssued(authorized.principal().principal(), tenantId(authorized.principal()),
                authorized.space(), authorized.grant().path(), read ? "presigned-read" : "presigned-write",
                expiresAtEpochMillis, authorized.grant().workerUrl());
    }

    private Resolved resolve(UserIdentity user, String kind, String catalog, String schema,
            String name, String path, FileOperation operation) {
        UserIdentity principal = requireUser(user);
        FileSpaceType type = parseKind(kind);
        FileSpace space = spaces.find(type, catalog, schema, name)
                .orElseThrow(() -> new PangrovaException(
                        PangrovaErrorCode.METADATA_FILE_SPACE_NOT_FOUND,
                        kind + " not found: " + catalog + "." + schema + "." + name));
        principal = subject(principal, space);
        authorize(principal, space, operation);
        return descriptor(principal, space, path, operation);
    }

    /** Resolves and authorizes a long-lived Stage link within the shared authority boundary. */
    public StageLink stageLink(UserIdentity user, String catalog, String schema, String name, String path) {
        return context.authority().read(() -> stageLinkAuthorized(user, catalog, schema, name, path));
    }

    private StageLink stageLinkAuthorized(UserIdentity user, String catalog, String schema, String name, String path) {
        UserIdentity principal = requireUser(user);
        FileSpace space = spaces.find(FileSpaceType.STAGE, catalog, schema, name)
                .orElseThrow(() -> new PangrovaException(PangrovaErrorCode.METADATA_FILE_SPACE_NOT_FOUND,
                        "Stage not found: " + catalog + "." + schema + "." + name));
        principal = subject(principal, space);
        authorizeStageLink(principal, space);
        String relative = requireObjectPath(path);
        return new StageLink(space, principal, relative);
    }

    public void stageLinkIssued(StageLink authorized) {
        context.audit().urlIssued(authorized.principal().principal(), tenantId(authorized.principal()),
                authorized.space(), authorized.path(), "stage", null, "");
    }

    /** Actual Stage and storage-profile revisions frozen by the public import intent. */
    public record StageHeadScope(UUID stageId, java.time.Instant stageRevision, String profileName,
                                 String profileIncarnationId, long profileRevision) {}

    /** Issues a metadata-only grant for the exact external Stage, never a same-name replacement. */
    public FileAccessGrant stageImportHead(UserIdentity user, StageHeadScope expected, String path) {
        return stageHead(user, expected, path, null, null, null, Long.MAX_VALUE);
    }

    /** Internal publication proof. The exact version, extent, checksum and horizon are signed into the grant. */
    public FileAccessGrant stageRetentionProof(UserIdentity user, String datasetTenant, StageHeadScope expected,
            String path, StageObjectRetention.Challenge challenge) {
        Objects.requireNonNull(challenge).requireInlineProofBudget();
        return stageHead(user, expected, path, challenge, null, Objects.requireNonNull(datasetTenant), Long.MAX_VALUE);
    }

    /** Used only by the original protected Dataset after validating its selected member and range. */
    public FileAccessGrant stageRetentionWindow(UserIdentity user, String datasetTenant, StageHeadScope expected,
            String path, StageObjectRetention.Challenge challenge, StageObjectRetention.Window window,
            java.time.Instant notAfter) {
        Objects.requireNonNull(window).requireExtent(challenge.revision());
        return stageHead(user, expected, path, challenge, window, Objects.requireNonNull(datasetTenant),
                Objects.requireNonNull(notAfter).toEpochMilli());
    }

    private FileAccessGrant stageHead(UserIdentity user, StageHeadScope expected, String path,
            StageObjectRetention.Challenge challenge, StageObjectRetention.Window window, String datasetTenant,
            long notAfterEpochMillis) {
        return context.authority().read(() -> {
            var current = authorizedStage(user, datasetTenant, expected);
            var operation = window != null ? FileOperation.RETENTION_WINDOW
                    : (challenge == null ? FileOperation.HEAD : FileOperation.RETENTION_PROOF);
            return issue(descriptor(current.subject(), current.space(), requireObjectPath(path), operation,
                    current.profile(), challenge, window, notAfterEpochMillis), operation);
        });
    }

    /** Rechecks current exact Stage/profile and tenant rights without minting another grant. */
    public void requireCurrentRetentionStage(UserIdentity user, String datasetTenant, StageHeadScope expected) {
        requireCurrentRetentionStages(user, datasetTenant, List.of(expected));
    }

    /** Checks the complete bounded Stage cohort under one original shared authorization gate.
     * No provider or Worker I/O, no transfer tickets, no new authorization owner.
     */
    public void requireCurrentRetentionStages(UserIdentity user, String datasetTenant, List<StageHeadScope> expected) {
        Objects.requireNonNull(datasetTenant);
        var scopes = List.copyOf(expected);
        if (scopes.isEmpty() || scopes.size() > MAX_RETENTION_STAGE_COHORT) {
            throw new IllegalArgumentException("Exact nonempty bounded Stage retention cohort required");
        }
        var distinct = scopes.stream().distinct().toList();
        context.authority().read(() -> {
            for (var scope : distinct) authorizedStage(user, datasetTenant, scope);
            return null;
        });
    }

    private AuthorizedStage authorizedStage(UserIdentity user, String datasetTenant, StageHeadScope expected) {
        FileSpace space = spaces.find(expected.stageId()).filter(value ->
                value.type() == FileSpaceType.STAGE && value.external()
                        && value.updatedAt().equals(expected.stageRevision())
                        && value.storageProfile().equals(expected.profileName()))
                .orElseThrow(() -> new AccessDeniedException("Exact Stage source no longer exists"));
        var principal = subject(requireUser(user), space);
        if (datasetTenant != null && !tenantId(principal).equals(datasetTenant)) {
            throw new AccessDeniedException("Stage and Dataset media must share the authorized tenant");
        }
        authorize(principal, space, FileOperation.HEAD);
        var revision = profileFor(space);
        if (!revision.incarnationId().equals(expected.profileIncarnationId())
                || revision.revision() != expected.profileRevision()
                || revision.profile().type() != org.pangrova.common.enums.StorageType.S3
                || !revision.profile().credentials().isEmpty()) {
            throw new AccessDeniedException("Exact Stage storage source changed");
        }
        if (!(access instanceof StorageProfileAccessControl profileAccess)) {
            throw new AccessDeniedException("Storage profile authorization is unavailable");
        }
        profileAccess.checkCanReadStorageProfile(principal, revision.profile().name());
        return new AuthorizedStage(space, principal, revision);
    }

    private record AuthorizedStage(FileSpace space, UserIdentity subject,
            org.pangrova.file.api.profile.StorageProfileRevision profile) {}

    /** Re-authorizes one immutable Stage ID before issuing its bounded transfer ticket. */
    public FileAccessGrant stageRead(UserIdentity user, UUID id, String path) {
        return context.authority().read(() -> stageReadAuthorized(user, id, path));
    }

    private FileAccessGrant stageReadAuthorized(UserIdentity user, UUID id, String path) {
        UserIdentity principal = requireUser(user);
        FileSpace space = spaces.find(id).filter(value -> value.type() == FileSpaceType.STAGE)
                .orElseThrow(() -> new PangrovaException(PangrovaErrorCode.METADATA_FILE_SPACE_NOT_FOUND,
                        "Stage link no longer exists"));
        principal = subject(principal, space);
        authorizeStageLink(principal, space);
        Resolved resolved = descriptor(principal, space, requireObjectPath(path), FileOperation.READ);
        context.audit().granted(principal.principal(), tenantId(principal), space,
                resolved.grant().path(), FileOperation.READ, resolved.grant().expiresAtEpochMillis(),
                        resolved.grant().workerUrl());
        return resolved.grant();
    }

    private void authorizeStageLink(UserIdentity user, FileSpace space) {
        if (space.external()) {
            access.checkCanUseStage(user, space.catalog(), space.schema(), space.name());
        } else {
            access.checkCanReadStage(user, space.catalog(), space.schema(), space.name());
        }
    }

    /** Normalizes a relative object path and rejects an empty one. */
    public static String requireObjectPath(String path) {
        String normalized = normalizeRelativePath(path);
        if (normalized.isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID,
                    "Stage file URL requires a non-empty object path");
        }
        return normalized;
    }

    private Resolved descriptor(UserIdentity principal, FileSpace space, String path,
            FileOperation normalizedOperation) {
        return descriptor(principal, space, path, normalizedOperation, profileFor(space));
    }

    private Resolved descriptor(UserIdentity principal, FileSpace space, String path,
            FileOperation normalizedOperation, org.pangrova.file.api.profile.StorageProfileRevision revision) {
        return descriptor(principal, space, path, normalizedOperation, revision, null, null, Long.MAX_VALUE);
    }

    private Resolved descriptor(UserIdentity principal, FileSpace space, String path, FileOperation normalizedOperation,
            org.pangrova.file.api.profile.StorageProfileRevision revision, StageObjectRetention.Challenge challenge,
            StageObjectRetention.Window window, long notAfterEpochMillis) {
        StorageProfile profile = revision.profile();
        String baseKey = space.external()
                ? FileSpaceLayout.externalBaseKey(space, profile)
                : FileSpaceLayout.managedKey(space, profile);
        String normalizedPath = normalizeRelativePath(path);
        // Validating against the resolved root rejects escapes before a descriptor exists.
        var storage = new ObjectLocation(profile, baseKey);
        storage.key(normalizedPath);
        if (challenge != null && (!normalizedPath.equals(storage.requireRevisionPath(profile.type(),
                challenge.revision())) || challenge.retainThroughEpochMillis() <= context.clock().getAsLong())) {
            throw new AccessDeniedException("Retention proof differs from the authorized Stage scope or horizon");
        }
        String workerUrl = selectWorker();
        long now = context.clock().getAsLong();
        long expiresAt = Math.addExact(now, context.ttl().toMillis());
        if (challenge != null) {
            expiresAt = Math.min(Math.min(expiresAt, Math.addExact(now, StageObjectRetention.IO_TIMEOUT.toMillis())),
                    challenge.retainThroughEpochMillis());
        }
        expiresAt = Math.min(expiresAt, notAfterEpochMillis);
        if (expiresAt <= now) {
            throw new AccessDeniedException("Original retained media owner deadline expired");
        }
        var route = FileStorageRoute.fromProfile(profile);
        // A legacy consumer cannot silently reinterpret an explicit CNAME as a virtual-hosted endpoint.
        String legacyEndpoint = route == null ? profile.endpoint() : "";
        String encoded = encode(new FileAccessDescriptorPayload(profile.name(), profile.type(),
                profile.bucket(), profile.prefix(), legacyEndpoint, profile.region(),
                profile.isPathStyleAccess(), baseKey, normalizedPath, normalizedOperation.wireName(),
                expiresAt, space.id().toString(), principal.principal(), tenantId(principal),
                revision.incarnationId(), revision.revision(), route, challenge,
                challenge == null ? null : StageObjectRetention.StorageFence.from(profile), window));
        context.authority().requireCurrentSubject(principal, space);
        String signature = FileAccessSignature.sign(context.signingSecret(), encoded);
        return new Resolved(space, principal, new FileAccessGrant(workerUrl, encoded, signature,
                normalizedOperation.wireName(), normalizedPath, expiresAt), new StageHeadScope(space.id(),
                space.updatedAt(), profile.name(), revision.incarnationId(), revision.revision()));
    }

    private void authorize(UserIdentity user, FileSpace space, FileOperation operation) {
        if (space.type() == FileSpaceType.VOLUME) {
            access.checkCanReadVolume(user, space.catalog(), space.schema(), space.name());
            if (writes(operation)) {
                access.checkCanWriteVolume(user, space.catalog(), space.schema(), space.name());
            }
            return;
        }
        access.checkCanUseStage(user, space.catalog(), space.schema(), space.name());
        if (writes(operation)) {
            access.checkCanWriteStage(user, space.catalog(), space.schema(), space.name());
        } else {
            access.checkCanReadStage(user, space.catalog(), space.schema(), space.name());
        }
    }

    private static boolean writes(FileOperation operation) {
        return switch (operation) {
            case WRITE, DELETE -> true;
            case HEAD, RETENTION_PROOF, RETENTION_WINDOW, READ, LIST -> false;
        };
    }

    private org.pangrova.file.api.profile.StorageProfileRevision profileFor(FileSpace space) {
        String name = space.storageProfile().isBlank()
                ? context.managedProfileName() : space.storageProfile();
        if (name.isBlank()) {
            throw notConfigured(space, "no storage profile is configured");
        }
        var profile = profiles.getCurrentRevision(name);
        if (profile.isEmpty()) {
            throw notConfigured(space, "storage profile '" + name + "' does not exist");
        }
        return profile.get();
    }

    private String selectWorker() {
        List<String> endpoints = context.workerEndpoints().get().stream()
                .filter(endpoint -> endpoint != null && !endpoint.isBlank())
                .toList();
        if (endpoints.isEmpty()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "No active Worker is available to serve file bytes");
        }
        return endpoints.get(Math.floorMod(nextWorker.getAndIncrement(), endpoints.size()));
    }

    private String encode(FileAccessDescriptorPayload payload) {
        try {
            return Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(mapper.writeValueAsBytes(payload));
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("File access descriptor is not serializable", failure);
        }
    }

    private UserIdentity subject(UserIdentity authenticated, FileSpace space) {
        var resolved = context.authority().resolve(authenticated, space);
        if (resolved == null || !authenticated.principal().equals(resolved.principal())
                || tenantId(resolved) == null || tenantId(resolved).isBlank()) {
            throw new AccessDeniedException("File authority must retain the subject and resolve its current tenant");
        }
        return resolved;
    }

    private static UserIdentity requireUser(UserIdentity user) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AccessDeniedException("Authenticated principal is required for file access");
        }
        return user;
    }

    private static FileSpaceType parseKind(String kind) {
        String normalized = kind == null ? "" : kind.trim().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "volumes", "volume" -> FileSpaceType.VOLUME;
            case "stages", "stage" -> FileSpaceType.STAGE;
            default -> throw new PangrovaException(PangrovaErrorCode.VALIDATION_INVALID_ARGUMENT,
                    "File space kind must be 'volumes' or 'stages'");
        };
    }

    /** Returns the space-relative path kept in the descriptor after rejecting unsafe input. */
    private static String normalizeRelativePath(String path) {
        String relative = path == null ? "" : path.trim();
        while (relative.startsWith("/")) {
            relative = relative.substring(1);
        }
        if (relative.isEmpty()) {
            return "";
        }
        if (relative.indexOf('%') >= 0 || relative.indexOf('\\') >= 0
                || relative.indexOf('?') >= 0 || relative.indexOf('#') >= 0) {
            throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID,
                    "File path contains a reserved character");
        }
        for (String segment : relative.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw new PangrovaException(PangrovaErrorCode.FILE_PATH_INVALID,
                        "File path contains an unsafe segment");
            }
        }
        return relative;
    }

    private static String tenantId(UserIdentity user) {
        return user.attributes().get("tenant_id");
    }

    private static PangrovaException notConfigured(FileSpace space, String detail) {
        return new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED,
                "Storage is not configured for " + space.qualifiedName() + ": " + detail);
    }

    /**
     * Immutable settings for descriptor issuance.
     *
     * @param managedProfileName fallback profile for spaces without an explicit one
     * @param ttl                descriptor lifetime
     * @param clock              epoch-millisecond clock
     * @param workerEndpoints    active Worker base URLs
     * @param audit              file-operation audit sink
     * @param signingSecret      coordinator/Worker shared secret
     * @param authority          durable read gate and tenant membership using the registries' database
     */
    public record FileSpaceAccessContext(String managedProfileName, Duration ttl,
            LongSupplier clock, Supplier<List<String>> workerEndpoints,
            FileGrantAudit audit, String signingSecret,
            org.pangrova.file.api.authority.FileSpaceAuthority authority) {

        public FileSpaceAccessContext {
            Objects.requireNonNull(ttl, "ttl must not be null");
            Objects.requireNonNull(clock, "clock must not be null");
            Objects.requireNonNull(workerEndpoints, "workerEndpoints must not be null");
            Objects.requireNonNull(audit, "audit must not be null");
            Objects.requireNonNull(authority, "authority must not be null");
            if (ttl.isNegative() || ttl.isZero()) {
                throw new IllegalArgumentException("descriptor ttl must be positive");
            }
            if (signingSecret == null || signingSecret.isBlank()) {
                throw new IllegalArgumentException("descriptor signing secret is required");
            }
            managedProfileName = managedProfileName == null ? "" : managedProfileName.trim();
        }

        /** Convenience factory with the standard five-minute descriptor lifetime. */
        public static FileSpaceAccessContext of(String managedProfileName,
                Supplier<List<String>> workerEndpoints, FileGrantAudit audit,
                String signingSecret, org.pangrova.file.api.authority.FileSpaceAuthority authority) {
            return new FileSpaceAccessContext(managedProfileName, Duration.ofMinutes(5),
                    System::currentTimeMillis, workerEndpoints, audit, signingSecret, authority);
        }
    }

    /**
     * Wire shape of a signed descriptor; field names must match the Worker record exactly.
     */
    record FileAccessDescriptorPayload(String profileName,
            org.pangrova.common.enums.StorageType type, String bucket, String prefix,
            String endpoint, String region, boolean pathStyleAccess, String baseKey,
            String path, String operation, long expiresAtEpochMillis, String spaceId,
            String subject, String tenantId, String profileIncarnationId, long profileRevision,
            @JsonInclude(JsonInclude.Include.NON_NULL) FileStorageRoute route,
            @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.Challenge retentionChallenge,
            @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.StorageFence retentionStorageFence,
            @JsonInclude(JsonInclude.Include.NON_NULL) StageObjectRetention.Window retentionWindow) {
    }

    private record Resolved(FileSpace space, UserIdentity principal, FileAccessGrant grant, StageHeadScope scope) {
    }

    public record StageLink(FileSpace space, UserIdentity principal, String path) {}

    record UrlGrant(FileAccessGrant grant, FileSpace space, UserIdentity principal) {
        @Override public String toString() { return "UrlGrant[authorized]"; }
    }
}
