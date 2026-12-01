package org.pangrova.worker.copy;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.BlobObjectId;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.Map;
import java.util.Set;

/** One current typed source authority reused by governed-content and private exact publication modes. */
final class StageSourceAdmission {
    private StageSourceAdmission() {}

    record Admitted(StageImportManifest.CopyScope scope, ObjectLocation location) {}

    static Admitted resolve(PrepareStageImportRequest request, StageImportSourceHttp.Redemption response,
            SourceObjectAccess sourceAccess, String backendSha256, long maxBytes, Set<String> allowedMimeTypes) {
        var source = response.source();
        var entry = new StageImportManifest.Source(source.relativePath(), source.immutableVersion(),
                source.etag(), source.sizeBytes());
        if (!Sha256Digests.equalSha256(request.source().scope().sourceSha256(), entry.sha256())
                || !Sha256Digests.equalSha256(backendSha256, response.backendSha256())
                || !request.source().scope().cleanupOnly()
                        && (!allowedMimeTypes.contains(source.mimeType()) || entry.sizeBytes() > maxBytes)) {
            throw new AccessDeniedException("Stage source differs from current immutable Worker policy");
        }
        var authorized = sourceAccess.authorizedProfile(profile(response.profile()));
        var location = sourceLocation(authorized, source);
        var scope = new StageImportManifest.CopyScope(request.source().scope().tenantId(), authorized.name(),
                response.backendSha256(), entry);
        return new Admitted(scope, location);
    }

    static StageImportManifest.CopyReceipt receipt(StageImportSourceHttp.Receipt value) {
        return new StageImportManifest.CopyReceipt(value.sourceSha256(),
                new BlobObjectId(value.tenantScope(), value.contentSha256(), value.sizeBytes()),
                value.backendSha256(), value.mimeType());
    }

    static StorageProfile profile(StageImportSourceHttp.Profile value) {
        var mode = value.addressingMode();
        return new StorageProfile(value.name(), value.type(), value.bucket(), value.prefix(), value.endpoint(),
                value.region(), Map.of(), Map.of("path-style-access", Boolean.toString(mode.pathStyle()),
                        StorageAddressingMode.OPTION, mode.literal()));
    }

    /** Pure location reconstruction; the caller already authorized the current secret-free profile. */
    static ObjectLocation sourceLocation(StorageProfile profile, StageImportSourceHttp.Source source) {
        try {
            var location = new ObjectLocation(profile, source.baseKey());
            if (!location.baseKey().equals(source.baseKey())) {
                throw new AccessDeniedException("Stage source root is not canonical");
            }
            location.key(source.relativePath());
            return location;
        } catch (PangrovaException invalidLocation) {
            throw new AccessDeniedException("Stage source is outside the canonical admitted root");
        }
    }
}
