package org.pangrova.coordinator.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;

import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.CanonicalTaskRequestTestFixture;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.observability.api.tracing.enums.SpanKind;
import org.pangrova.observability.api.tracing.Context;
import org.pangrova.observability.api.tracing.Span;
import org.pangrova.observability.api.tracing.TextMapGetter;
import org.pangrova.observability.api.tracing.TextMapSetter;
import org.pangrova.observability.api.tracing.TracingProvider;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.scheduler.api.exception.TaskDispatchException;
import org.junit.jupiter.api.Test;

/**
 * Validates that RemoteTaskDispatcher injects trace context into outgoing HTTP headers.
 * Uses a recording TracingProvider — no mocks.
 *
 * <p>Fixtures are built before dispatch so an unusable Worker snapshot surfaces as its own
 * failure instead of being reported as a missing trace injection.</p>
 */
class RemoteTaskDispatcherTracePropagationTest {

    private static final String TRACEPARENT =
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    @Test
    void dispatch_injectsTraceContextHeaders() {
        RecordingTracingProvider recorder = new RecordingTracingProvider();
        RemoteTaskDispatcher dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), recorder);
        SubmitTaskRequest request = dummyRequest();
        WorkerInfo worker = unreachableWorker();

        assertThatThrownBy(() -> dispatcher.dispatch(request, worker))
                .isInstanceOf(TaskDispatchException.class);

        assertThat(recorder.injectCalled).isTrue();
    }

    @Test
    void dispatch_usesHttpRequestBuilderAsCarrier() {
        RecordingTracingProvider recorder = new RecordingTracingProvider();
        RemoteTaskDispatcher dispatcher = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), recorder);
        SubmitTaskRequest request = dummyRequest();
        WorkerInfo worker = unreachableWorker();

        assertThatThrownBy(() -> dispatcher.dispatch(request, worker))
                .isInstanceOf(TaskDispatchException.class);

        assertThat(recorder.lastCarrier).isInstanceOf(HttpRequest.Builder.class);
        HttpRequest.Builder carrier = (HttpRequest.Builder) recorder.lastCarrier;
        @SuppressWarnings("unchecked")
        TextMapSetter<Object> setter = (TextMapSetter<Object>) recorder.lastSetter;
        setter.set(carrier, "traceparent", TRACEPARENT);
        assertThat(carrier.build().headers().firstValue("traceparent")).contains(TRACEPARENT);
    }

    @Test
    void noOpTracingProvider_doesNotThrow() {
        RemoteTaskDispatcher dispatcher = new RemoteTaskDispatcher(
                CircuitBreakerPolicy.noOp(), new NoOpTracingProvider());
        SubmitTaskRequest request = dummyRequest();
        WorkerInfo worker = unreachableWorker();

        assertThatThrownBy(() -> dispatcher.dispatch(request, worker))
                .isInstanceOf(TaskDispatchException.class);
    }

    private static SubmitTaskRequest dummyRequest() {
        return CanonicalTaskRequestTestFixture.request(
                "task-trace-1", "q-trace-1", 0, 0,
                TaskKind.TASK_KIND_READ, "plan".getBytes(StandardCharsets.UTF_8));
    }

    private static WorkerInfo unreachableWorker() {
        return TestWorkerInfoBuilder.active("w-trace", "unreachable-host", 99999, 0);
    }

    /**
     * Real TracingProvider that records whether inject() was called.
     * Delegates span operations to NoOp — only tracks propagation calls.
     */
    private static final class RecordingTracingProvider implements TracingProvider {

        private final NoOpTracingProvider delegate = new NoOpTracingProvider();
        volatile boolean injectCalled;
        volatile Object lastCarrier;
        volatile TextMapSetter<?> lastSetter;

        @Override
        public Span startSpan(String name, SpanKind kind) {
            return delegate.startSpan(name, kind);
        }

        @Override
        public Span startSpan(String name, SpanKind kind, Context parent) {
            return delegate.startSpan(name, kind, parent);
        }

        @Override
        public Span currentSpan() {
            return delegate.currentSpan();
        }

        @Override
        public <C> void inject(Context context, C carrier, TextMapSetter<C> setter) {
            injectCalled = true;
            lastCarrier = carrier;
            lastSetter = setter;
        }

        @Override
        public <C> Context extract(Context context, C carrier, TextMapGetter<C> getter) {
            return delegate.extract(context, carrier, getter);
        }
    }
}
