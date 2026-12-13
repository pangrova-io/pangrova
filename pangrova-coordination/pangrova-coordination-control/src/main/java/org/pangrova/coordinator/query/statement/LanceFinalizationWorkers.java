package org.pangrova.coordinator.query.statement;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.LanceCompactionFinalWorkerLease;
import org.pangrova.scheduler.api.enums.HealthState;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.BiPredicate;

/** Selects distinct already qualified and registered private Worker targets; never creates or admits a role. */
final class LanceFinalizationWorkers {
    private LanceFinalizationWorkers() {}

    record Target(LanceCompactionFinalWorkerLease.Target worker, URI origin) {}

    record Pair(Target producer, Target observer) {
        Pair {
            var left = producer.worker();
            var right = observer.worker();
            if (left.workerId().equals(right.workerId())
                    || left.identity().admissionDomainId().equals(right.identity().admissionDomainId())
                    || left.identity().incarnationId().equals(right.identity().incarnationId())
                    || producer.origin().equals(observer.origin())) {
                throw new IllegalArgumentException("Lance finalization requires two independent registered processes");
            }
        }

        private boolean matches(Pair actual) {
            return producer.equals(actual.producer()) && observer.equals(actual.observer());
        }
    }

    static Optional<Pair> select(List<WorkerInfo> active,
            BiPredicate<WorkerInfo, LanceCompactionFinalWorkerLease.Role> qualified) {
        var ordered = active.stream().filter(LanceFinalizationWorkers::admitted)
                .sorted(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .toList();
        for (var candidate : ordered) {
            if (!qualified.test(candidate, LanceCompactionFinalWorkerLease.Role.PRODUCER)) continue;
            for (var observer : ordered) {
                if (independent(candidate, observer)
                        && qualified.test(observer, LanceCompactionFinalWorkerLease.Role.OBSERVER)) {
                    return Optional.of(new Pair(target(candidate), target(observer)));
                }
            }
        }
        return Optional.empty();
    }

    static void requireCurrent(Pair original, List<WorkerInfo> current,
            BiPredicate<WorkerInfo, LanceCompactionFinalWorkerLease.Role> qualified) {
        var producer = registered(current, original.producer(), qualified,
                LanceCompactionFinalWorkerLease.Role.PRODUCER);
        var observer = registered(current, original.observer(), qualified,
                LanceCompactionFinalWorkerLease.Role.OBSERVER);
        if (!original.matches(new Pair(producer, observer))) {
            throw new IllegalStateException("Original Lance finalization registration has changed");
        }
    }

    private static Target registered(List<WorkerInfo> current, Target expected,
            BiPredicate<WorkerInfo, LanceCompactionFinalWorkerLease.Role> qualified,
            LanceCompactionFinalWorkerLease.Role role) {
        var workers = current.stream().filter(worker -> worker.workerId().equals(expected.worker().workerId()))
                .toList();
        if (workers.size() != 1 || !admitted(workers.get(0)) || !qualified.test(workers.get(0), role)) {
            throw new IllegalStateException("Lance finalization target is no longer the uniquely registered Worker");
        }
        return target(workers.get(0));
    }

    private static boolean admitted(WorkerInfo worker) {
        return worker.healthState() == HealthState.ACTIVE && worker.copyTaskTlsPort() > 0
                && worker.workerExecutionIdentity() != null;
    }

    private static boolean independent(WorkerInfo producer, WorkerInfo observer) {
        var source = producer.workerExecutionIdentity();
        var target = observer.workerExecutionIdentity();
        return !producer.workerId().equals(observer.workerId())
                && !source.admissionDomainId().equals(target.admissionDomainId())
                && !source.incarnationId().equals(target.incarnationId())
                && !origin(producer).equals(origin(observer));
    }

    private static Target target(WorkerInfo worker) {
        return new Target(new LanceCompactionFinalWorkerLease.Target(worker.workerId(),
                worker.workerExecutionIdentity()), origin(worker));
    }

    private static URI origin(WorkerInfo worker) {
        try {
            return new URI("https", null, worker.host(), worker.copyTaskTlsPort(), null, null, null);
        } catch (URISyntaxException failure) {
            throw new IllegalArgumentException("Invalid registered private Worker address", failure);
        }
    }
}
