package org.pangrova.server.bootstrap;

import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.MetaClientConfig;
import org.pangrova.metastore.client.SelectedMetaScope;
import org.pangrova.metastore.client.codec.MetaWireCodec;

import java.util.Objects;
import java.util.Arrays;
import java.nio.charset.StandardCharsets;

/** One actual selected Java host connection and immutable initial route; does not mint actor enrollment. */
public final class MetaClientDeployment implements AutoCloseable {
    private final MetaClient client;
    private final MetaRoute route;

    /** Opens the sole configured channel with the operator-selected initial route. */
    public MetaClientDeployment(MetaDeploymentSettings settings) {
        Objects.requireNonNull(settings);
        if (!Arrays.equals(settings.scopeId(), "system/root-directory/v1".getBytes(StandardCharsets.US_ASCII))) {
            throw new IllegalArgumentException("Meta hosts must configure the exact selected initial root route");
        }
        route = new MetaRoute(settings.clusterIncarnation(), settings.groupId(), settings.scopeId(),
                settings.ownerEpoch(), settings.directoryRevision(), settings.authorityEpoch());
        client = new MetaClient(new MetaClientConfig(settings.host(), settings.port(), settings.tlsServerName(),
                settings.clusterIncarnation(), settings.groupId(), settings.rootCa(),
                settings.certificateChain(), settings.privateKey(), settings.peerCertificateSha256()));
    }

    public MetaClient client() { return client; }
    public MetaRoute route() { return route; }
    /** Binds the initial root to this exact deployment channel. */
    public SelectedMetaScope rootScope() {
        return SelectedMetaScope.bind(client, MetaWireCodec.encodeRoute(route));
    }
    public org.pangrova.metastore.client.MetaBackupAuthorityClient backupAuthority(
            String logicalId, String processIncarnation) {
        return client.backupAuthority(route, logicalId, processIncarnation);
    }

    @Override public void close() { client.close(); }
}
