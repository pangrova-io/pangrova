package org.pangrova.filesystem.oss.blob;

import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.filesystem.oss.client.OssSdkClients;

import java.io.Serializable;

/** The explicit credential authority shared by OSS v2 and the legacy-format client adapter. */
record OssExplicitCredentials(String accessKey, String secretKey, String token) implements Serializable {
    private static final long serialVersionUID = 1L;

    static OssExplicitCredentials require(StorageProfile profile) {
        OssSdkClients.requireExplicitCredentials(profile);
        return new OssExplicitCredentials(profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken());
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }

    boolean session() { return !blank(token); }

    @Override public String toString() { return "OssExplicitCredentials[REDACTED]"; }
}
