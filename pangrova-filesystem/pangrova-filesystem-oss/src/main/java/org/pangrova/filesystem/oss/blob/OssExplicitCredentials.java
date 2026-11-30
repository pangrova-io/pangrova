package org.pangrova.filesystem.oss.blob;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.Serializable;
import java.util.Set;

/** The explicit credential authority shared by OSS v2 and the legacy-format client adapter. */
record OssExplicitCredentials(String accessKey, String secretKey, String token) implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Set<String> KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    static OssExplicitCredentials require(StorageProfile profile) {
        if (profile.type() != StorageType.OSS || !KEYS.containsAll(profile.credentials().keySet())
                || blank(profile.accessKeyId()) || blank(profile.secretAccessKey())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED, "Incomplete OSS credentials");
        }
        return new OssExplicitCredentials(profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken());
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    boolean session() { return !blank(token); }

    @Override public String toString() { return "OssExplicitCredentials[REDACTED]"; }
}
