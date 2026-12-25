package org.pangrova.server.meta.backup;

import com.google.protobuf.ByteString;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.pangrova.server.bootstrap.MetaEnrollmentReadiness;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** Independent dedicated backup role. No SQL, Worker FILE, PG or alternate storage authority. */
public final class PangrovaMetaBackupProviderMain {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(PangrovaMetaBackupProviderMain.class);

    private PangrovaMetaBackupProviderMain() {}

    /** Starts only the original dedicated authenticated provider endpoint. */
    public static void main(String[] args) throws Exception {
        var configPath = VerifiedRoleDeployment.argument(args, "--config").orElseThrow(
                () -> new IllegalArgumentException("Explicit private backup provider configuration required"));
        MetaBackupProviderSettings.requirePrivateFile(configPath);
        var config = ServerConfigurationLoader.load(args, "meta-backup-provider.yml");
        if (java.util.Arrays.asList(args).contains("--print-storage-scope")) {
            LOG.info("event=meta_backup_storage_scope scopeSha256={}", MetaBackupProviderSettings.inspectScope(config));
            MetaBackupProviderSettings.inspectCapturedScopes(config).forEach((alias, digest) ->
                    LOG.info("event=meta_backup_captured_scope alias={} scopeSha256={}", alias, digest));
            return;
        }
        var settings = MetaBackupProviderSettings.from(config);
        MetaBackupProviderSettings.requirePrivateFile(settings.meta().privateKey());
        var process = ProcessIncarnationStore.open(settings.processState());
        var host = new Host(settings, process);
        try {
            host.start();
            Runtime.getRuntime().addShutdownHook(new Thread(host::close, "meta-backup-provider-shutdown"));
            host.server.awaitTermination();
        } finally {
            host.close();
        }
    }

    private static final class Host {
        private final MetaBackupProviderSettings settings;
        private final ProcessIncarnationStore process;
        private ExecutorService rpc;
        private ExecutorService operations;
        private ScheduledThreadPoolExecutor cancellation;
        private MetaClientDeployment meta;
        private MetaBackupObjectProvider provider;
        private BackupProviderRoutes captured;
        private Server server;
        private boolean closed;

        Host(MetaBackupProviderSettings settings, ProcessIncarnationStore process) {
            this.settings = settings;
            this.process = process;
        }

        void start() throws Exception {
            process.claimAuthority("meta-backup-provider");
            // The original process lock now owns this private child. Unknown leftover spool
            // files never authorize a replay or silent cleanup; an operator must reconcile them.
            try (var staged = Files.list(settings.stagingDirectory())) {
                if (staged.findAny().isPresent()) {
                    throw new IllegalStateException("Backup spool contains unresolved prior local files");
                }
            }
            var identity = process.identity();
            MetaEnrollmentReadiness.await(settings.readinessDirectory(), identity, settings.meta(),
                    Duration.ofMinutes(10));
            meta = new MetaClientDeployment(settings.meta());
            ByteString providerLeaf;
            try (var input = Files.newInputStream(settings.meta().certificateChain())) {
                providerLeaf = ByteString.copyFrom(Sha256Digests.sha256().digest(
                        CertificateFactory.getInstance("X.509").generateCertificate(input).getEncoded()));
            }
            var authority = meta.client().backupAuthority(meta.route(), settings.logicalId(), identity.incarnationId());
            int cap = settings.maxOperations();
            rpc = bounded(Math.multiplyExact(cap, 2));
            operations = bounded(cap);
            cancellation = new ScheduledThreadPoolExecutor(cap);
            cancellation.setRemoveOnCancelPolicy(true);
            provider = MetaBackupObjectProvider.open(settings.location(), settings.maxObjectBytes(),
                    settings.maximumInitialRetention(), cancellation);
            captured = BackupProviderRoutes.open(provider, settings.capturedLocations(),
                    settings.maxObjectBytes(), settings.maximumInitialRetention(), cancellation,
                    settings.retentionExtensionScopes(), settings.receiptIndexWriteScopes());
            var service = new MetaBackupProviderService(provider, captured, authority, providerLeaf,
                    settings.stagingDirectory(),
                    settings.callCap(), cap, settings.maxCapturedWitnessBytes(), settings.maxOriginalIntentBytes(),
                    operations, cancellation);
            var tls = GrpcSslContexts.forServer(settings.meta().certificateChain().toFile(),
                    settings.meta().privateKey().toFile()).trustManager(settings.meta().rootCa().toFile())
                    .clientAuth(ClientAuth.REQUIRE).build();
            server = NettyServerBuilder.forAddress(new InetSocketAddress(settings.bindHost(), settings.port()))
                    .sslContext(tls).executor(rpc).maxInboundMessageSize(MetaBackupProviderService.MAX_INBOUND_BYTES)
                    .addService(ServerInterceptors.intercept(service.bind(), new MetaBackupPeer())).build().start();
        }

        synchronized void close() {
            if (closed) return;
            process.closeAfterDrain(() -> {
                // Stop intake, join real RPC/SDK work, then retire provider, cancellation and channel.
                if (server != null) {
                    server.shutdown();
                    try {
                        if (!server.awaitTermination(settings.callCap().plusSeconds(5).toMillis(),
                                TimeUnit.MILLISECONDS)) {
                            server.shutdownNow();
                            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Backup provider RPC did not physically drain");
                            }
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("Backup provider shutdown interrupted", failure);
                    }
                }
                join(operations);
                join(rpc);
                ResourceCloser.closeAll(null, () -> { if (captured != null) captured.close(); },
                        () -> { if (provider != null) provider.close(); }, () -> join(cancellation),
                        () -> { if (meta != null) meta.close(); });
            });
            closed = true;
        }

        private static ExecutorService bounded(int threads) {
            return new ThreadPoolExecutor(threads, threads, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(threads), new ThreadPoolExecutor.AbortPolicy());
        }

        private static void join(ExecutorService executor) {
            if (executor == null) return;
            executor.shutdown();
            try {
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Backup provider executor did not physically stop");
                }
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Backup provider executor shutdown interrupted", failure);
            }
        }
    }
}
