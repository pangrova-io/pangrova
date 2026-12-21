package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.WorkerOptions;
import org.pangrova.worker.catalog.WorkerCompactionStageRole;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.transport.CompactionStageChannel;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/** Opt-in deployment composition. Catalog discovery alone never installs a physical compaction backend. */
@Internal
public final class WorkerCompactionRuntimeBootstrap {
    private static final int MAX_PEER_CREDENTIAL_BYTES = 4096;

    private WorkerCompactionRuntimeBootstrap() {}

    /** Installs the qualified stage resources before the production Worker starts accepting tasks. */
    public static void install(PangrovaConfiguration config, WorkerBootstrap bootstrap) {
        install(config, bootstrap, Optional.empty());
    }

    /** Adds a separately accepted planner to the transport already owned by the physical stages. */
    public static void install(PangrovaConfiguration config, WorkerBootstrap bootstrap,
            Optional<LanceRecordedPlanningWorkerRole> planner) {
        install(config, bootstrap, planner, Optional.empty());
    }

    /** Reuses one stage channel for recorded planning and the explicitly qualified finalizer. */
    public static void install(PangrovaConfiguration config, WorkerBootstrap bootstrap,
            Optional<LanceRecordedPlanningWorkerRole> planner, Optional<LanceFinalizationWorkerRole> finalization) {
        Objects.requireNonNull(planner);
        Objects.requireNonNull(finalization);
        var configured = read(config);
        if (configured.isEmpty()) {
            if (planner.isPresent()) {
                throw new IllegalStateException("Lance planning requires configured compaction stage control");
            }
            if (finalization.isPresent()) {
                throw new IllegalStateException("Lance finalization requires configured compaction stage control");
            }
            return;
        }
        var settings = configured.orElseThrow();
        if (!(bootstrap.catalogResourceResolver() instanceof WorkerCatalogRuntime catalogs)) {
            throw new IllegalStateException("Qualified compaction requires the installed Worker catalog runtime");
        }
        String credential = loadCredential(settings.credentialFile());
        if (credential.equals(config.getString(WorkerOptions.INTERNAL_AUTH_SECRET))) {
            throw new IllegalStateException("Compaction peer credential must be independently provisioned");
        }
        var selected = WorkerCompactionStageRole.selected(config.getString(WorkerOptions.COMPACTION_STAGE_ROLES));
        boolean requireWorkerIdentity = planner.isPresent() || finalization.isPresent()
                || selected.stream().anyMatch(WorkerCompactionStageRole::needsRegisteredWorkerCertificate);
        var stageControl = new CompactionStageChannel(settings.origin(), credential, settings.concurrent(),
                stageTls(config, settings.rootCa(), requireWorkerIdentity));
        // A Native rewrite role transfers its staged output through the Worker's own object-store
        // accessors, so this deployment owns one factory and retires it with the backend.
        ObjectStoreAccessorFactory accessors;
        try {
            accessors = ObjectStoreAccessorFactory.discover();
        } catch (RuntimeException | Error failure) {
            // The transport already owns resources even when provider discovery cannot finish.
            ResourceCloser.closeAll(failure, stageControl::close);
            throw failure;
        }
        Runnable closeDeployment = () -> ResourceCloser.closeAll(null, stageControl::close, accessors::close);
        try {
            var resources = selected.stream().map(role -> role.resources(catalogs, stageControl, settings.directory(),
                            settings.fileLimit(), settings.spoolLimit(), config)).toList();
            planner.ifPresent(binding -> binding.install(bootstrap, stageControl, settings.concurrent()));
            finalization.ifPresent(role -> role.install(bootstrap, stageControl, catalogs, accessors,
                    settings.concurrent()));
            // The HTTP owner joins after stage leases and before the shared catalog inventory closes.
            bootstrap.installCompactionResources(resources, settings.concurrent(), settings.queue(),
                    closeDeployment, () -> accessors);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure, closeDeployment);
            throw failure;
        }
    }

    static javax.net.ssl.SSLContext stageTls(PangrovaConfiguration config, Path rootCa, boolean requireWorkerIdentity) {
        if (!requireWorkerIdentity) {
            return org.pangrova.transport.http.tls.PemTlsTrust.context(rootCa);
        }
        if (!config.getBoolean(WorkerOptions.TRANSPORT_TLS_ENABLED)) {
            throw new IllegalStateException("Qualified Lance compaction requires the original Worker TLS identity");
        }
        var chain = Path.of(required(config.getString(WorkerOptions.TRANSPORT_TLS_CERTIFICATE_CHAIN_PATH),
                "Worker TLS certificate chain"));
        var key = Path.of(required(config.getString(WorkerOptions.TRANSPORT_TLS_PRIVATE_KEY_PATH),
                "Worker TLS private key"));
        if (!chain.isAbsolute() || !key.isAbsolute() || !Files.isRegularFile(chain) || !Files.isRegularFile(key)) {
            throw new IllegalArgumentException(
                    "Qualified Lance compaction requires existing absolute Worker TLS paths");
        }
        return org.pangrova.transport.http.tls.PemMutualTls.context(chain, key, rootCa);
    }

    static Optional<Settings> read(PangrovaConfiguration config) {
        if (!config.getBoolean(WorkerOptions.COMPACTION_STAGE_ENABLED)) return Optional.empty();
        String origin = config.getString(WorkerOptions.COMPACTION_STAGE_ORIGIN);
        var settings = new Settings(URI.create(required(origin, "control origin")),
                Path.of(required(config.getString(WorkerOptions.COMPACTION_STAGE_ROOT_CA), "stage TLS trust roots")),
                Path.of(required(config.getString(WorkerOptions.COMPACTION_STAGE_CREDENTIAL_FILE),
                        "peer credential file")),
                Path.of(required(config.getString(WorkerOptions.COMPACTION_STAGE_DIRECTORY), "stage directory")),
                config.getLong(WorkerOptions.COMPACTION_STAGE_FILE_LIMIT),
                config.getLong(WorkerOptions.COMPACTION_STAGE_SPOOL_LIMIT),
                config.getInt(WorkerOptions.COMPACTION_STAGE_CONCURRENCY),
                config.getInt(WorkerOptions.COMPACTION_STAGE_QUEUE));
        return Optional.of(settings);
    }

    private static String required(String value, String description) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Qualified compaction requires " + description);
        }
        return value;
    }

    private static String loadCredential(Path file) {
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_PEER_CREDENTIAL_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_PEER_CREDENTIAL_BYTES) {
                throw new IllegalStateException("Invalid stage peer credential file size");
            }
            return required(new String(bytes, StandardCharsets.UTF_8).strip(), "peer credential");
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot read configured compaction peer credential file", failure);
        }
    }

    record Settings(URI origin, Path rootCa, Path credentialFile, Path directory, long fileLimit, long spoolLimit,
            int concurrent, int queue) {
        Settings {
            requireOrigin(origin);
            if (!rootCa.isAbsolute() || !Files.isRegularFile(rootCa)
                    || !credentialFile.isAbsolute() || !Files.isRegularFile(credentialFile)
                    || !directory.isAbsolute() || !Files.isDirectory(directory)) {
                throw new IllegalArgumentException("Qualified compaction requires existing absolute paths");
            }
            if (fileLimit <= 0 || spoolLimit < fileLimit || concurrent <= 0 || queue <= 0) {
                throw new IllegalArgumentException("Qualified compaction requires bounded resources");
            }
            if (concurrent > Integer.MAX_VALUE - queue) {
                throw new ArithmeticException("integer overflow");
            }
            if (spoolLimit > Long.MAX_VALUE / concurrent) {
                throw new ArithmeticException("long overflow");
            }
        }

        private static void requireOrigin(URI origin) {
            Objects.requireNonNull(origin);
            // A local role configuration never weakens the independently authenticated HTTPS control transport.
            if (!"https".equals(origin.getScheme()) || origin.getHost() == null || origin.getRawUserInfo() != null
                    || origin.getRawQuery() != null || origin.getRawFragment() != null
                    || (!origin.getRawPath().isEmpty() && !"/".equals(origin.getRawPath()))) {
                throw new IllegalArgumentException("Compaction control requires a qualified HTTPS origin");
            }
        }
    }
}
