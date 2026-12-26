package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.persistence.workflow.api.maintenance.PaimonCompactionRecoveryRetirement;
import org.pangrova.persistence.workflow.api.maintenance.enums.PaimonCompactionPreparationPhase;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonCompactionRecoveryRetirement;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore;
import org.pangrova.persistence.table.postgresql.maintenance.JdbcTableControlMaintenanceStore;
import org.pangrova.protocol.catalog.PaimonCatalogFormat;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.identity.CatalogDeploymentIdentity;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.ownership.TableControlService;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A successor JVM runs the real Coordinator HA and prepared-publication recovery with its own role inventory. */
public final class PaimonPreparedRecoveryProcess {
    private static final Duration LEASE = Duration.ofMinutes(2);
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration PROCESS_TIMEOUT = Duration.ofSeconds(45);
    private static final String NODE = "paimon-compact-successor";

    private PaimonPreparedRecoveryProcess() {}

    /** Only the isolated integration database is passed to the successor, never a Worker or object-store credential. */
    public static void recover(DataSource db, Path directory, UUID run, CatalogExecutionBinding binding,
            String tenant) throws Exception {
        var source = db.unwrap(PGSimpleDataSource.class);
        Files.createDirectory(directory);
        Path args = directory.resolve("coordinator.args");
        Path log = directory.resolve("coordinator.log");
        Path receipt = directory.resolve("recovery.pid");
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.writeString(args, "-Xmx384m\n-cp\n" + quote(cp) + "\n" + PaimonPreparedRecoveryProcess.class.getName()
                + "\n" + quote(receipt.toString()) + "\n" + run + "\n"
                + Base64.getEncoder().encodeToString(binding.toByteArray()) + "\n" + quote(tenant) + "\n");
        var command = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "@" + args).redirectErrorStream(true).redirectOutput(log.toFile());
        command.environment().put("PANGROVA_TEST_RECOVERY_JDBC_URL", source.getURL());
        command.environment().put("PANGROVA_TEST_RECOVERY_JDBC_USER", source.getUser());
        if (source.getPassword() != null) {
            command.environment().put("PANGROVA_TEST_RECOVERY_JDBC_PASSWORD", source.getPassword());
        }
        Process child = command.start();
        try {
            assertThat(child.waitFor(PROCESS_TIMEOUT.toSeconds(), TimeUnit.SECONDS))
                    .withFailMessage(() -> diagnostic(log)).isTrue();
            assertThat(child.exitValue()).withFailMessage(() -> diagnostic(log)).isZero();
            assertThat(Long.parseLong(Files.readString(receipt))).isEqualTo(child.pid())
                    .isNotEqualTo(ProcessHandle.current().pid());
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var db = new PGSimpleDataSource();
        db.setURL(System.getenv("PANGROVA_TEST_RECOVERY_JDBC_URL"));
        db.setUser(System.getenv("PANGROVA_TEST_RECOVERY_JDBC_USER"));
        db.setPassword(System.getenv("PANGROVA_TEST_RECOVERY_JDBC_PASSWORD"));
        var runId = UUID.fromString(args[1]);
        var binding = CatalogExecutionBinding.parseFrom(Base64.getDecoder().decode(args[2]));
        perform(db, runId, binding, args[3]);
        Files.writeString(Path.of(args[0]), Long.toString(ProcessHandle.current().pid()));
    }

    private static void perform(DataSource db, UUID runId, CatalogExecutionBinding binding, String tenant) {
        var executor = Executors.newSingleThreadExecutor();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var leases = new JdbcDistributedLease(db);
        var anchors = new JdbcExecutionAnchorStore(db);
        var history = new TableControlMaintenanceService(new JdbcTableControlMaintenanceStore(db));
        var catalog = new PostgresCatalogDeploymentRepository(db);
        var store = new JdbcTableControlStore(db);
        var tables = new TableControlService(store, name -> {
            var descriptor = catalog.getCatalogDescriptor(name).orElseThrow();
            return new CatalogDeploymentIdentity(descriptor.incarnationId(), descriptor.revision());
        });
        PaimonCompactionRecoveryRetirement retirement = new JdbcPaimonCompactionRecoveryRetirement(db);
        var stages = new AtomicInteger();
        var genericRetirements = new AtomicInteger();
        var qualifications = new AtomicInteger();
        try (var inventory = ConnectorPluginInventory.open(PaimonPreparedRecoveryProcess.class.getClassLoader(),
                     ConnectorRole.COORDINATOR, Optional.empty(), ConnectorServiceContracts.INSTANCE);
                var ha = new HighAvailabilityCoordinationService(leases,
                        new HighAvailabilityCoordinationService.CoordinationConfig(120_000, 30_000), anchors);
                var journal = new JdbcQueryStateJournal(db, new StateJournalConfig("JDBC", null, 50, 20, 24, 50_000));
                var poll = new RecoveredTaskDrainPoll(journal, event -> {
                    stages.incrementAndGet();
                    throw new AssertionError("Already joined original Worker must not be contacted again");
                }, claim -> {
                    genericRetirements.incrementAndGet();
                    throw new AssertionError("Prepared compaction requires its format terminal proof");
                }, executor, 20)) {
            var factory = PaimonAuthoritativeCatalogFactory.create(db, value -> {
                throw new AssertionError("Recovery of retained immutable metadata does not resolve secrets");
            }, new JdbcCurrentModelAuthority(),
                    inventory.bundledService("paimon", PaimonCatalogFormat.class), store).orElseThrow();
            var qualification = new CoordinatorCompactionDeployment(target -> Optional.empty(),
                    (worker, security, work) -> Optional.empty(), 1, LEASE, operations -> {
                        throw new AssertionError("Successor publication must not open a new stage transport");
                    }, Optional.of((candidate, candidateTenant) -> {
                        qualifications.incrementAndGet();
                        return candidate.equals(binding) && candidateTenant.equals(tenant);
                    }));
            var runtime = new PaimonCompactionRecoveryRuntime(ha, leases, history, tables, retirement,
                    Optional.of(factory), qualification);
            assertThat(retirement.observePreparation(runId)).isEqualTo(PaimonCompactionPreparationPhase.SEALED);
            assertThat(history.requireRun(runId).state()).isEqualTo(MaintenanceRunState.RUNNING);
            poll.installCompactionRecovery(runtime);
            poll.start(scheduler);
            runtime.enable();
            ha.onFailover(ignored -> {
                var admitted = ha.claimExpiredExecutions(256);
                var selected = admitted.stream().filter(claim -> claim.executionId().equals(runId.toString())).toList();
                assertThat(selected).hasSize(1);
                // Other ordinary test fixture executions remain under their own recovery lifecycle.
                admitted.stream().filter(claim -> !selected.contains(claim)).forEach(ha::yieldExecution);
                poll.track(List.copyOf(selected));
            });
            try {
                ha.start(NODE);
                assertThat(ha.isLeader(NODE)).isTrue();
                await().atMost(RECOVERY_TIMEOUT).until(() -> ha.isQueryRetired(runId.toString()));
                assertThat(history.requireRun(runId).state()).isEqualTo(MaintenanceRunState.SUCCEEDED);
                assertThat(qualifications).hasPositiveValue();
                assertThat(stages).hasValue(0);
                assertThat(genericRetirements).hasValue(0);
                var leaseKey = "table-maintenance:" + history.requireRun(runId).tableId();
                assertThat(leases.currentHolder(leaseKey)).isEmpty();
            } finally {
                runtime.seal();
            }
        } finally {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }
    }

    private static String quote(String argument) {
        return "\"" + argument.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    private static String diagnostic(Path log) {
        try {
            return Files.readString(log);
        } catch (java.io.IOException failure) {
            return failure.toString();
        }
    }
}
