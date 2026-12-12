package org.pangrova.filesystem.oss.client;

import java.util.Objects;
import java.util.Set;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;

/** Provider-local SDK setup. Both FILE and object owners close their own client. */
public final class OssSdkClients {
    private static final Set<String> KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    private OssSdkClients() {}

    /** Constructs one SDK client with bounded transport; the caller owns its close. */
    public static OSSClient open(OssStorageSettings settings, CredentialsProvider credentials, SSLContext tlsContext) {
        Objects.requireNonNull(settings, "settings");
        var transport = new OssHttpTransport(settings, tlsContext);
        try {
            return OSSClient.newBuilder().region(settings.region()).endpoint(settings.endpoint().toString())
                    .usePathStyle(settings.pathStyleAccess())
                    .useCName(settings.addressingMode() == StorageAddressingMode.CNAME).retryMaxAttempts(1)
                    .credentialsProvider(credentials).httpClient(transport).build();
        } catch (RuntimeException | Error failure) {
            try {
                transport.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Resolves only the explicit credentials from this profile; never falls back to the environment. */
    public static CredentialsProvider explicitCredentials(StorageProfile profile) {
        requireExplicitCredentials(profile);
        return !blank(profile.sessionToken())
                ? new StaticCredentialsProvider(
                        profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken())
                : new StaticCredentialsProvider(profile.accessKeyId(), profile.secretAccessKey());
    }

    /** Checks the same explicit profile for both the v1 format supplier and the v2 object owner. */
    public static void requireExplicitCredentials(StorageProfile profile) {
        if (profile.type() != StorageType.OSS || !KEYS.containsAll(profile.credentials().keySet())
                || blank(profile.accessKeyId()) || blank(profile.secretAccessKey())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED, "Incomplete OSS credentials");
        }
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
}
