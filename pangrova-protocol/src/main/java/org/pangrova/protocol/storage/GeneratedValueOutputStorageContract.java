package org.pangrova.protocol.storage;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactExecutionKind;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWorkKind;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.TabularOutputCohort;

import java.net.URI;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Independently qualified generated output, not index storage or permission to enroll a provider. */
@Internal
public final class GeneratedValueOutputStorageContract {
    private static final String TYPE = "GENERATED_COLUMN_VALUES";
    private static final String VALUES = "GENERATED_VALUES";
    private static final String LOCATORS = "ROW_LOCATORS";

    private GeneratedValueOutputStorageContract() {}

    /** Non-file schemes cannot use the legacy local writer or bypass the independent output role. */
    public static boolean requiresVersionedStorageLocation(String location) {
        if (location == null || location.isBlank()) return true;
        if (location.startsWith("/") && !location.startsWith("//")) return false;
        try {
            URI parsed = URI.create(location);
            return !"file".equals(parsed.getScheme()) || parsed.getRawAuthority() != null
                    || !java.nio.file.Path.of(parsed).isAbsolute();
        } catch (IllegalArgumentException invalid) {
            return true;
        }
    }

    public static boolean requiresVersionedOutput(ArtifactWriteBinding output) {
        return TYPE.equals(output.getArtifactType()) && output.hasStorageAuthority();
    }

    /** Freeze only the original generated-value source-map template after independent storage qualification. */
    public static ArtifactWriteBinding freezeOriginalTemplate(String tenant, ArtifactStorageAuthority authority,
            ArtifactWriteBinding original) {
        if (original.hasStorageAuthority() || !original.getExpectedSourceObjectIdsList().isEmpty()
                || original.getPublicationFencingToken() != 0 || !original.getIdempotencyKey().isEmpty()
                || !original.getWorkUnitId().isEmpty() || !original.getOutputScopeId().isEmpty()
                || original.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_UNSPECIFIED) {
            throw invalid("Generated remote output requires its original unbound template");
        }
        var frozen = original.toBuilder().setStorageAuthority(authority).build();
        requireStorage(frozen);
        String suffix = "/v2/tenants/" + Sha256Digests.sha256Hex(Objects.requireNonNull(tenant)).substring(0, 32)
                + "/artifacts/" + original.getArtifactId() + "/generation-" + original.getGeneration();
        if (tenant.isBlank() || !authority.getRootUri().endsWith(suffix)) {
            throw invalid("Generated remote output differs from its exact tenant generation root");
        }
        return frozen;
    }

    /** Check two original physical roles from the already retained bound source-map attempt. */
    public static void requireOriginalReceipts(String tenant, ArtifactWriteBinding original, String workerTenant,
            ArtifactWriteBinding bound, List<ArtifactObject> objects) {
        requireOriginalBinding(tenant, original, workerTenant, bound);
        requirePair(bound, bound.getWorkUnitId(), bound.getPublicationFencingToken(), objects);
        if (!bound.getExpectedSourceObjectIds(0).equals(objects.get(0).getSourceObjectId())) {
            throw invalid("Generated remote output differs from its original source object");
        }
    }

    /** Check the exact independent original task before any Worker-local provider credentials are projected. */
    public static void requireOriginalBinding(String tenant, ArtifactWriteBinding original, String workerTenant,
            ArtifactWriteBinding bound) {
        requireStorage(bound);
        if (tenant == null || tenant.isBlank() || !tenant.equals(workerTenant) || !original.equals(bound)
                || bound.getWorkKind() != ArtifactWorkKind.ARTIFACT_WORK_KIND_SOURCE_MAP
                || bound.getExpectedSourceObjectIdsCount() != 1 || bound.getWorkUnitId().isBlank()
                || bound.getPublicationFencingToken() <= 0 || bound.getIdempotencyKey().isBlank()
                || !bound.getOutputScopeId().isEmpty()) {
            throw invalid("Generated remote output differs from its original source-map page owner");
        }
        String suffix = "/v2/tenants/" + Sha256Digests.sha256Hex(tenant).substring(0, 32)
                + "/artifacts/" + bound.getArtifactId() + "/generation-" + bound.getGeneration();
        if (!bound.getStorageAuthority().getRootUri().endsWith(suffix)) {
            throw invalid("Generated remote output differs from its original tenant");
        }
    }

    /** Replay the original page's exact pair against the original durable graph, never latest provider objects. */
    public static void requirePair(ArtifactWriteBinding target, String page, long fence, List<ArtifactObject> objects) {
        requireStorage(target);
        if (objects.size() != 2) throw invalid("Generated output requires the exact two physical source roles");
        var values = objects.stream().filter(object -> VALUES.equals(object.getObjectRole())).findFirst().orElseThrow(
                () -> invalid("Generated output lacks its original value object"));
        var locators = objects.stream().filter(object -> LOCATORS.equals(object.getObjectRole()))
                .findFirst().orElseThrow(
                    () -> invalid("Generated output lacks its original locator object"));
        if (values.getRowCount() != locators.getRowCount()
                || !values.getSourceObjectId().equals(locators.getSourceObjectId())
                || values.getObjectId().equals(locators.getObjectId())) {
            throw invalid("Generated output physical pair differs from its exact source rows");
        }
        requireReceiptForPage(target, page, fence, values);
        requireReceiptForPage(target, page, fence, locators);
    }

    /** Validate one exact provider receipt at the original source-page attempt and content-addressed URI. */
    public static ExactObjectRevision requireReceiptForPage(ArtifactWriteBinding target, String page, long fence,
            ArtifactObject object) {
        StorageType provider = requireStorage(target);
        boolean correctRole = VALUES.equals(object.getObjectRole()) && object.getOrdinal() == 0
                || LOCATORS.equals(object.getObjectRole()) && object.getOrdinal() == 1;
        if (page == null || page.isBlank() || fence <= 0 || !correctRole
                || object.getSourceObjectId().isBlank() || object.getObjectId().isBlank()
                || !object.getUnknownFields().asMap().isEmpty()
                || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT
                || object.getRowCount() < 0 || object.getSizeBytes() <= 0
                || object.getSizeBytes() > ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES
                || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || object.getChecksum().getDigest().size() != 32
                || !object.getEncryptionKeyRef().equals(target.getEncryptionKeyRef()) || !object.hasExactRevision()) {
            throw invalid("Generated output lacks the exact original versioned physical role");
        }
        String root = target.getStagingUri() + "/attempt-" + Sha256Digests.sha256Hex(page + ":" + fence);
        String checksum = HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray());
        String expected = root + "/" + object.getObjectRole() + "-" + checksum + ".bin";
        if (!expected.equals(object.getOpaqueUri())) {
            throw invalid("Generated output differs from its exact original page fence and immutable byte key");
        }
        var revision = ArtifactStorageAuthorityContract
                .requireQualifiedTypedRevision(target.getStorageAuthority(), object)
                .orElseThrow(() -> invalid("Generated output lacks its original provider version"));
        if (revision.provider() != provider) throw invalid("Generated output provider differs from its original owner");
        return revision;
    }

    /** Verify a published original member without trusting a latest-key read or substituting index scope. */
    public static ExactObjectRevision requirePublishedObject(
            ArtifactStorageAuthority authority, ArtifactObject object) {
        boolean values = VALUES.equals(object.getObjectRole()) && object.getOrdinal() == 0;
        boolean locator = LOCATORS.equals(object.getObjectRole()) && object.getOrdinal() == 1;
        if ((!values && !locator) || object.getObjectId().isBlank() || object.getSourceObjectId().isBlank()
                || object.getScope() != ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT
                || !object.getUnknownFields().asMap().isEmpty() || !object.getEncryptionKeyRef().isEmpty()
                || object.getSizeBytes() <= 0
                || object.getSizeBytes() > ArtifactStorageAuthorityContract.MAX_VERSIONED_OBJECT_BYTES
                || object.getRowCount() < 0
                || object.getChecksum().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || object.getChecksum().getDigest().size() != 32) {
            throw invalid("Published generated value lacks its original immutable member identity");
        }
        String prefix = authority.getRootUri() + "/attempt-";
        String suffix = "/" + object.getObjectRole() + "-"
                + HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray()) + ".bin";
        String uri = object.getOpaqueUri();
        if (!uri.startsWith(prefix) || !uri.endsWith(suffix)
                || uri.length() != prefix.length() + 64 + suffix.length()
                || !Sha256Digests.isSha256Hex(uri.substring(prefix.length(), prefix.length() + 64))) {
            throw invalid("Published generated value differs from its original content-addressed attempt key");
        }
        return ArtifactStorageAuthorityContract.requireQualifiedTypedRevision(authority, object)
                .orElseThrow(() -> invalid("Published generated value lacks its exact provider version"));
    }

    /** Recheck that both published original physical roles came from exactly the same fenced source attempt. */
    public static void requirePublishedPair(ArtifactStorageAuthority authority, List<ArtifactObject> members) {
        if (members.size() != 2) throw invalid("Published generated source lacks its exact two original members");
        ArtifactObject first = members.get(0);
        ArtifactObject second = members.get(1);
        requirePublishedObject(authority, first);
        requirePublishedObject(authority, second);
        if (first.getObjectRole().equals(second.getObjectRole()) || first.getObjectId().equals(second.getObjectId())
                || !first.getSourceObjectId().equals(second.getSourceObjectId())
                || first.getRowCount() != second.getRowCount()
                || !attemptRoot(first).equals(attemptRoot(second))) {
            throw invalid("Published generated source differs from its original fenced physical pair");
        }
    }

    private static String attemptRoot(ArtifactObject object) {
        String uri = object.getOpaqueUri();
        return uri.substring(0, uri.lastIndexOf('/'));
    }

    private static StorageType requireStorage(ArtifactWriteBinding target) {
        if (!requiresVersionedOutput(target) || !target.getUnknownFields().asMap().isEmpty()
                || target.getExecutionKind() != ArtifactExecutionKind.ARTIFACT_EXECUTION_KIND_BUILD
                || !target.getFormat().equals(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                || target.getFormat().getMajorVersion() != 3
                || !target.getRowLocator().equals(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                || !target.getArtifactId().matches("generated-values-[0-9a-f]{64}")
                || !Sha256Digests.isSha256Hex(target.getGeneration()) || target.getSourceId().isBlank()
                || target.getSourceSnapshot().isBlank() || target.hasVerifiedMultipart()
                || !target.getEncryptionKeyRef().isEmpty() || target.hasTabularOutputSchema()
                || target.getIncludeTabularArrowSchemaIpc() || target.getTabularOutputLogicalTypesCount() != 0
                || target.getTabularOutputCohort() != TabularOutputCohort.TABULAR_OUTPUT_COHORT_UNSPECIFIED) {
            throw invalid("Generated remote output differs from its original v3 generation contract");
        }
        var authority = target.getStorageAuthority();
        if (!target.getStagingUri().equals(authority.getRootUri())
                || authority.getExactRevisionScopeSha256().size() != 32
                || !canonicalRoot(authority.getRootUri())) {
            throw invalid("Generated remote output requires its exact version-aware storage root");
        }
        return ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority)
                .orElseThrow(() -> invalid("Generated remote output requires an independently qualified provider"));
    }

    private static boolean canonicalRoot(String root) {
        return ArtifactStorageAuthorityContract.canonicalObjectRoot(root) && !root.endsWith("/")
                && URI.create(root).getRawPath().equals(URI.create(root).getPath());
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException(reason);
    }
}
