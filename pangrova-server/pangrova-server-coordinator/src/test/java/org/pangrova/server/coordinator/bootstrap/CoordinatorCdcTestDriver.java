package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.task.write.WriteCommitRecoveryService;
import org.pangrova.coordinator.scheduler.contract.SchedulerCancelResult;
import org.pangrova.coordinator.streaming.CdcTaskPlanner.CdcTaskPlan;
import org.pangrova.coordinator.streaming.CdcWriteAuthority;
import org.pangrova.coordinator.streaming.CdcWriteCommitCoordinator;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogHandle;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal;
import org.pangrova.persistence.query.api.state.RecoveredTaskDrainJournal;
import org.pangrova.persistence.query.api.transaction.WriteCommitQuarantineStore;
import org.pangrova.persistence.query.postgresql.transaction.JdbcCdcPreparedExecutionStore;
import org.pangrova.streaming.api.checkpoint.StreamOffsetStore;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.server.coordinator.bootstrap.enums.CdcVisit;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.StreamStateStore;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.streaming.coordinator.StreamDdlExecutor;

import javax.sql.DataSource;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;

/** Test-jar entry points for two-role CDC tests; no Coordinator production visibility is changed. */
public final class CoordinatorCdcTestDriver {
    private CoordinatorCdcTestDriver() {}

    public static LocalExecution localExecution(WriteCommitJournal journal,
            CoordinatorExecutionAuthority authority, WriteCommitRecoveryService recovery,
            WriteCommitQuarantineStore quarantine, CdcRecordConverterRegistry converters) {
        return new LocalCdcBatchExecutor(journal, authority, recovery, quarantine, converters)::execute;
    }

    @FunctionalInterface
    public interface LocalExecution {
        void execute(StreamState stream, CatalogHandle catalog, ConnectorSession session,
                CdcSourceReader reader, CdcWriteAuthority.CdcWritePlan writePlan, CdcTaskPlan plan,
                ExecutionAnchor anchor, BooleanSupplier stagingCancelled, Runnable fence,
                CdcWriteCommitCoordinator.Publisher publisher, CdcWriteCommitCoordinator.OffsetAcker acknowledge,
                Optional<CdcWatermarkPolicy> watermarkEnrollment);
    }

    public static void retireLocalCompletion(ExecutionAnchor anchor, CoordinatorExecutionAuthority authority) {
        JournaledCdcRuntime.retireLocalCompletion(anchor, authority);
    }

    public static boolean sameStreamRevision(StreamState expected, StreamState current) {
        return JournaledCdcRuntime.sameStreamRevision(expected, current);
    }

    public static ConnectorSession sessionFor(StreamState stream) {
        return StreamingBootstrap.sessionFor(stream);
    }

    static StreamingBootstrap streamingBootstrap(DataSource source) {
        return new StreamingBootstrap(new org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore(source),
                new org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore(source),
                CoordinatorBootstrapConfig.RealtimeEventIoBudget.disabled());
    }

    public static StreamingFixture streaming(DataSource dataSource) {
        var bootstrap = streamingBootstrap(dataSource);
        return new StreamingFixture(bootstrap.getDdlExecutor(), bootstrap.stateStore(), bootstrap.offsetStore(),
                bootstrap.sourceRegistry(), bootstrap.converterRegistry());
    }

    public record StreamingFixture(StreamDdlExecutor ddlExecutor, StreamStateStore stateStore,
            StreamOffsetStore offsetStore, CdcSourceRegistry sourceRegistry,
            CdcRecordConverterRegistry converterRegistry) {}

    public static Function<ExecutionAnchor, CdcVisit> preparedRecovery(
            HighAvailabilityCoordinationService coordination, JdbcCdcPreparedExecutionStore prepared) {
        return new CdcPreparedRecoveryRuntime(coordination, prepared)::visit;
    }

    public static DrainFixture recoveryDrain(RecoveredTaskDrainJournal journal,
            Function<TaskStateEvent, CompletableFuture<SchedulerCancelResult>> seal,
            Predicate<ExecutionAnchor> retire, Executor executor, long retryMillis) {
        return new DrainFixture(new RecoveredTaskDrainPoll(journal, seal, retire, executor, retryMillis));
    }

    public static final class DrainFixture implements AutoCloseable {
        private final RecoveredTaskDrainPoll poll;

        private DrainFixture(RecoveredTaskDrainPoll poll) {
            this.poll = poll;
        }

        public void installCdcRecovery(Function<ExecutionAnchor, CdcVisit> recovery) {
            poll.installCdcRecovery(recovery);
        }

        public void start(ScheduledExecutorService scheduler) {
            poll.start(scheduler);
        }

        public void track(List<ExecutionAnchor> claims) {
            poll.track(claims);
        }

        @Override
        public void close() {
            poll.close();
        }
    }
}
