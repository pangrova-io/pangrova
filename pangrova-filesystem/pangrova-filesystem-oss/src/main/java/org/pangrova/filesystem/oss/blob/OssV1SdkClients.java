package org.pangrova.filesystem.oss.blob;

import com.aliyun.oss.ClientBuilderConfiguration;
import com.aliyun.oss.OSS;
import com.aliyun.oss.OSSClientBuilder;
import com.aliyun.oss.common.auth.DefaultCredentialProvider;
import com.aliyun.oss.common.comm.Protocol;
import com.aliyun.oss.common.comm.SignVersion;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.filesystem.api.profile.StorageProfile;

import java.io.Serializable;
import java.net.URI;
import java.util.Set;

/** Compatibility supplier for libraries pinned to the OSS v1 SDK; object-plane IO remains OSS v2. */
public final class OssV1SdkClients {
    private static final int MAX_PORT = 65535;

    private OssV1SdkClients() {}

    /** The supplied format library owns each client; no default credential or redirect fallback. */
    public static Explicit explicit(StorageProfile profile) {
        var mode = profile.addressingMode();
        var credentials = OssExplicitCredentials.require(profile);
        URI endpoint = URI.create(profile.endpoint());
        if (endpoint.getHost() == null || profile.region().isBlank()
                || !Set.of("https", "http").contains(endpoint.getScheme())
                || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                || endpoint.getRawFragment() != null || endpoint.getPort() == 0 || endpoint.getPort() > MAX_PORT
                || !Set.of("", "/").contains(endpoint.getRawPath())) {
            throw new IllegalArgumentException("Explicit OSS client routing requires endpoint and region");
        }
        return new Explicit(profile.endpoint(), profile.region(), mode, credentials);
    }

    /** Serializable supplier state for a single explicitly scoped OSS v1 SDK. */
    public static final class Explicit implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String endpoint;
        private final String region;
        // Keep the legacy serialized pathStyle field; old serialized suppliers have cname=false.
        private final boolean pathStyle;
        private final boolean cname;
        private final OssExplicitCredentials credentials;

        private Explicit(String endpoint, String region, StorageAddressingMode mode,
                OssExplicitCredentials credentials) {
            this.endpoint = endpoint;
            this.region = region;
            this.pathStyle = mode.pathStyle();
            this.cname = mode == StorageAddressingMode.CNAME;
            this.credentials = credentials;
        }

        /** Fresh officially compatible client; OSS v4 requires the explicit configured region. */
        public OSS open() {
            return open(null);
        }

        // The trust override is package-private and used only by the isolated TLS qualification.
        OSS open(javax.net.ssl.X509TrustManager[] trustedRoots) {
            var config = new ClientBuilderConfiguration();
            config.setSignatureVersion(SignVersion.V4);
            config.setProtocol(endpoint.startsWith("https:") ? Protocol.HTTPS : Protocol.HTTP);
            config.setRedirectEnable(false);
            config.setExtractSettingFromEndpoint(false);
            config.setSLDEnabled(pathStyle);
            // V1's base configuration can heuristically reinterpret custom endpoints.
            // The builder's historical false default remains explicit; only admitted CNAME enables it.
            config.setSupportCname(cname);
            if (cname) config.setCnameExcludeList(java.util.List.of());
            if (trustedRoots != null) config.setX509TrustManagers(trustedRoots);
            var keys = credentials.session()
                    ? new DefaultCredentialProvider(
                            credentials.accessKey(), credentials.secretKey(), credentials.token())
                    : new DefaultCredentialProvider(credentials.accessKey(), credentials.secretKey());
            return OSSClientBuilder.create().endpoint(endpoint).region(region)
                    .credentialsProvider(keys).clientConfiguration(config).build();
        }

        @Override public String toString() { return "ExplicitOssV1Client[REDACTED]"; }
    }
}
