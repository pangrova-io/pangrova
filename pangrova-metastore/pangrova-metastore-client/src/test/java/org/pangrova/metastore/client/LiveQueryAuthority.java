package org.pangrova.metastore.client;

import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Three independently enrolled services share one signed Rust source and execution authority. */
public final class LiveQueryAuthority {
    private LiveQueryAuthority() {}

    public static void main(String[] args) throws Exception {
        var replies = new DataOutputStream(System.out);
        System.setOut(System.err);
        var services = new LiveQueryHostScenario.Recovery<Void>((a, b, c) ->
                serve(replies, List.of(a, b, c)), Integer.parseInt(args[5]), Boolean.parseBoolean(args[6]),
                args.length == 8 && Boolean.parseBoolean(args[7]));
        var scenario = new LiveQueryHostScenario<>(args[1], args[2], args[3], args[4],
                false, false, false, Optional.empty(), services);
        RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
    }

    private static void serve(DataOutputStream out, List<LiveQueryHostScenario.Deployment> services)
            throws IOException {
        var in = new DataInputStream(System.in);
        for (var service : services) {
            int request = in.read();
            if (request == -1) return;
            if (request != 1) throw new IOException("Unexpected enrollment command");
            var settings = describe(service);
            out.writeInt(settings.size());
            for (var entry : settings.entrySet()) {
                out.writeUTF(entry.getKey());
                out.writeUTF(entry.getValue());
            }
            out.flush();
            var id = CoordinatorProcessIdentity.parseDelimitedFrom(in);
            if (id == null) return;
            service.enroll().accept(id);
            out.writeBoolean(true);
            out.flush();
        }
        if (in.read() != -1) throw new IOException("Unexpected additional host");
    }

    static Map<String, String> endpoint(MetaClientConfig tls, org.pangrova.metastore.api.MetaRoute root) {
        return new java.util.HashMap<>(Map.ofEntries(
                Map.entry("meta.client.host", tls.hostname()),
                Map.entry("meta.client.tls-server-name", tls.tlsServerName()),
                Map.entry("meta.client.port", Integer.toString(tls.port())),
                Map.entry("meta.client.cluster-incarnation", java.util.HexFormat.of().formatHex(root.clusterIncarnation())),
                Map.entry("meta.client.group-id", java.util.HexFormat.of().formatHex(root.groupId())),
                Map.entry("meta.client.scope-id", java.util.HexFormat.of().formatHex(root.scopeId())),
                Map.entry("meta.client.owner-epoch", Long.toString(root.ownerEpoch())),
                Map.entry("meta.client.directory-revision", Long.toString(root.directoryRevision())),
                Map.entry("meta.client.authority-epoch", Long.toString(root.authorityEpoch())),
                Map.entry("meta.client.root-ca", tls.rootCa().toString()),
                Map.entry("meta.client.peer-certificate-sha256", tls.peerCertificateSha256())));
    }

    static Map<String, String> describe(LiveQueryHostScenario.Deployment deployment) {
        var tls = deployment.coordinator();
        var settings = endpoint(tls, deployment.root());
        settings.putAll(Map.ofEntries(
                Map.entry("meta.client.certificate-chain", tls.certificateChain().toString()),
                Map.entry("meta.client.private-key", tls.privateKey().toString()),
                Map.entry("meta.client.coordinator.enrollment-ready-directory", deployment.directory().toString()),
                Map.entry("meta.client.authentication-issuer.certificate-chain",
                        deployment.issuer().certificateChain().toString()),
                Map.entry("meta.client.authentication-issuer.private-key", deployment.issuer().privateKey().toString()),
                Map.entry("meta.client.query-journal-provider.certificate-chain",
                        deployment.provider().certificateChain().toString()),
                Map.entry("meta.client.query-journal-provider.private-key",
                        deployment.provider().privateKey().toString()),
                Map.entry("meta.client.task-window.certificate-chain",
                        deployment.taskWindow().certificateChain().toString()),
                Map.entry("meta.client.task-window.private-key",
                        deployment.taskWindow().privateKey().toString())));
        deployment.catalogProvider().ifPresent(provider -> {
            settings.put("meta.client.catalog-config-provider.certificate-chain", provider.certificateChain().toString());
            settings.put("meta.client.catalog-config-provider.private-key", provider.privateKey().toString());
        });
        deployment.qualityProvider().ifPresent(provider -> {
            settings.put("meta.client.quality-result-provider.certificate-chain", provider.certificateChain().toString());
            settings.put("meta.client.quality-result-provider.private-key", provider.privateKey().toString());
        });
        return settings;
    }
}
