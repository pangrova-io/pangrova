package org.pangrova.worker.function;

import org.pangrova.worker.function.enums.NativeFunctionType;
import org.pangrova.worker.exception.NativeRuntimeException;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.function.api.aggregate.AggregateFunction;
import org.pangrova.function.api.runtime.FunctionCallbackCosts;
import org.pangrova.function.api.runtime.FunctionCallbackScope;
import org.pangrova.function.api.scalar.BatchableScalarFunction;
import org.pangrova.function.api.metadata.FunctionMetadata;
import org.pangrova.function.api.scalar.ScalarFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for {@link NativeFunctionCallbacks}.
 * Tests registration, callback dispatch, error handling, and thread safety contracts.
 */
class NativeFunctionCallbacksTest {

    private NativeFunctionCallbacks bridge;

    @BeforeEach
    void setUp() {
        bridge = new NativeFunctionCallbacks();
    }

    @Test
    void absentFailureProjectorLeavesOrdinaryFailureUnprojected() {
        assertThat(bridge.describeAiFailure(new IllegalStateException("ordinary UDF error"))).isNull();
    }

    @Test
    void installedFailureProjectorOwnsProjection() {
        byte[] projected = {1, 2, 3};
        bridge.setFailureProjector(failure -> projected);

        assertThat(bridge.describeAiFailure(new IllegalStateException("ignored"))).isSameAs(projected);
    }

    // ---- Scalar registration ----

    @Test
    void registerAndEvaluateScalar() {
        ScalarFunction addFn = new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("my_add", "BIGINT", List.of("BIGINT", "BIGINT"));
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                long a = ((ColumnValue.LongValue) arguments.get(0)).value();
                long b = ((ColumnValue.LongValue) arguments.get(1)).value();
                return new ColumnValue.LongValue(a + b);
            }
        };

        bridge.registerScalar(addFn);

        assertThat(bridge.scalarCount()).isEqualTo(1);
        assertThat(bridge.scalarNames()).contains("my_add");

        Object result = bridge.evaluateScalar("my_add", new Object[]{10L, 20L});
        assertThat(result).isEqualTo(30L);
    }

    @Test
    void scalarEvaluationIsCaseInsensitive() {
        bridge.registerScalar(constantScalar("MiXeD_CaSe", "hello"));
        Object result = bridge.evaluateScalar("MIXED_CASE", new Object[]{});
        assertThat(result).isEqualTo("hello");
    }

    @Test
    void duplicateScalarRegistrationThrows() {
        bridge.registerScalar(constantScalar("dup_fn", "v1"));
        assertThatThrownBy(() -> bridge.registerScalar(constantScalar("dup_fn", "v2")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("already registered");
    }

    @Test
    void evaluateUnregisteredScalarThrows() {
        assertThatThrownBy(() -> bridge.evaluateScalar("nonexistent", new Object[]{}))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("not registered");
    }

    @Test
    void scalarEvaluationExceptionWrapped() {
        ScalarFunction throwingFn = new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("bad_fn", "INT", List.of());
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                throw new ArithmeticException("division by zero");
            }
        };
        bridge.registerScalar(throwingFn);

        assertThatThrownBy(() -> bridge.evaluateScalar("bad_fn", new Object[]{}))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("evaluation failed")
                .hasMessageContaining("division by zero");
    }

    @Test
    void scalarWithNullArguments() {
        ScalarFunction nullHandler = new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("null_fn", "VARCHAR", List.of("VARCHAR"));
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                if (arguments.get(0) instanceof ColumnValue.NullValue) {
                    return new ColumnValue.StringValue("was_null");
                }
                return arguments.get(0);
            }
        };
        bridge.registerScalar(nullHandler);

        Object result = bridge.evaluateScalar("null_fn", new Object[]{null});
        assertThat(result).isEqualTo("was_null");
    }

    @Test
    void scalarWithEmptyArguments() {
        bridge.registerScalar(constantScalar("no_args", "constant"));
        Object result = bridge.evaluateScalar("no_args", null);
        assertThat(result).isEqualTo("constant");
    }

    @Test
    void batchCardinalityMismatchFailsClosed() {
        bridge.registerScalar(new BatchableScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("bad_batch", "VARCHAR", List.of("VARCHAR"));
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                return arguments.get(0);
            }

            @Override
            public List<ColumnValue> invokeBatch(List<List<ColumnValue>> argumentsBatch) {
                return List.of(new ColumnValue.StringValue("too-few"));
            }
        });

        assertThatThrownBy(() -> bridge.evaluateBatch(
                "bad_batch", new Object[][]{{"a"}, {"b"}}, callbackAuthority(), new long[6]))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("returned 1 results for 2 rows");
    }

    @Test
    void overloadedRowSignatureIsWrappedAndNormalizedForNative() {
        bridge.registerScalar(new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("file_echo", "ROW", List.of("ROW"));
            }

            @Override
            public List<List<String>> getArgumentSignatures() {
                return List.of(List.of("VARCHAR"), List.of("ROW"));
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                assertThat(arguments.get(0)).isInstanceOf(ColumnValue.RowValue.class);
                return arguments.get(0);
            }
        });

        Object result = bridge.evaluateScalar("file_echo", new Object[]{new Object[]{
                "s3://bucket/a.png", "image/png", 10L, "sha256",
                java.time.LocalDateTime.of(2026, 1, 2, 3, 4)}});

        assertThat(result).isInstanceOf(Object[].class);
        assertThat((Object[]) result).hasSize(5);
        assertThat(((Object[]) result)[4]).isInstanceOf(Long.class);
        assertThat(bridge.buildDescriptors()).hasSize(2);
    }

    @Test
    void installedCallbackScopeReceivesAuthorityAndRestoresEnclosingState() {
        var observedAuthority = new AtomicReference<byte[]>();
        var boundTenant = new AtomicReference<String>();
        bridge.setCallbackScope(new FunctionCallbackScope() {
            @Override
            public <T> T call(byte[] canonicalExecutionContext, FunctionCallbackCosts costs, Supplier<T> callback) {
                observedAuthority.set(canonicalExecutionContext);
                boundTenant.set("tenant-a");
                try {
                    return callback.get();
                } finally {
                    boundTenant.set(null);
                }
            }
        });

        bridge.registerScalar(new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("scoped_tenant", "VARCHAR", List.of());
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                return new ColumnValue.StringValue(boundTenant.get());
            }
        });

        byte[] authority = callbackAuthority();
        long[] costs = new long[6];
        Object[] result = bridge.evaluateBatch("scoped_tenant", new Object[][]{{}}, authority, costs);
        assertThat(costs[0]).isZero();
        assertThat(costs[2]).isNotNegative();
        assertThat(costs[4]).isZero();
        assertThat(costs[5]).isGreaterThanOrEqualTo(-1);

        assertThat(result).containsExactly("tenant-a");
        assertThat(observedAuthority.get()).isEqualTo(authority);
        assertThat(boundTenant.get()).isNull();
    }

    @Test
    void callbackCostLayoutIsRequiredBeforeInvokingTheFunction() {
        bridge.registerScalar(constantScalar("measured", "value"));
        assertThatThrownBy(() -> bridge.evaluateBatch(
                "measured", new Object[][]{{}}, callbackAuthority(), new long[5]))
                .isInstanceOf(IllegalArgumentException.class);
        long[] costs = new long[6];
        assertThat(bridge.evaluateBatch("measured", new Object[][]{{}, {}}, callbackAuthority(), costs))
                .containsExactly("value", "value");
        assertThat(costs[0]).isZero();
        assertThat(costs[4]).isZero();
    }

    @Test
    void nativeBatchMetricsAreReplacedForEachCallAndCountOnlyAdmittedTransport() {
        bridge.registerScalar(new BatchableScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("echo_batch", "VARCHAR", List.of("VARCHAR"));
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                return arguments.get(0);
            }
        });
        var governed = new AtomicBoolean(true);
        bridge.setCallbackScope(new FunctionCallbackScope() {
            @Override
            public <T> T call(byte[] authority, FunctionCallbackCosts costs, Supplier<T> callback) {
                if (governed.getAndSet(false)) {
                    costs.markGoverned();
                    costs.recordTransport(23);
                    costs.recordTransport(37);
                }
                return callback.get();
            }
        });
        long[] costs = new long[6];
        Object[][] rows = {{"你好"}, {"a\0b"}};
        assertThat(bridge.evaluateBatch("echo_batch", rows, callbackAuthority(), costs))
                .containsExactly("你好", "a\0b");
        assertThat(costs[0]).isEqualTo(2);
        assertThat(costs[4]).isEqualTo(60);
        assertThat(bridge.evaluateBatch("echo_batch", rows, callbackAuthority(), costs))
                .containsExactly("你好", "a\0b");
        assertThat(costs[0]).isEqualTo(1);
        assertThat(costs[1]).isNotNegative();
        assertThat(costs[2]).isNotNegative();
        assertThat(costs[3]).isNotNegative();
        assertThat(costs[4]).isZero();
        assertThat(costs[5]).isGreaterThanOrEqualTo(-1);
    }

    private static byte[] callbackAuthority() {
        var request = org.pangrova.testing.testkit.CanonicalTaskRequestTestFixture.builder(
                        "task-a", "query-a", 0, 0,
                        org.pangrova.protocol.v2.TaskKind.TASK_KIND_READ, new byte[]{1})
                .setSecurity(org.pangrova.protocol.v2.SecurityContext.newBuilder()
                        .setTenantId("tenant-a").setPrincipal("alice"))
                .setResourceGrant(org.pangrova.protocol.v2.StageResourceGrant.newBuilder()
                        .setGrantId("grant").setCpuSlots(1).setNativeMemoryBytes(1048576))
                .build();
        return org.pangrova.protocol.catalog.CanonicalTaskRequests.callbackFor(request).toByteArray();
    }

    // ---- Aggregate registration ----

    @Test
    void registerAndEvaluateAggregate() {
        AggregateFunction sumFn = new AggregateFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata("my_sum", "BIGINT", List.of("BIGINT"));
            }

            @Override
            public Object createAccumulator() {
                return new long[]{0L};
            }

            @Override
            public void addInput(Object accumulator, List<ColumnValue> arguments) {
                long[] acc = (long[]) accumulator;
                acc[0] += ((ColumnValue.LongValue) arguments.get(0)).value();
            }

            @Override
            public ColumnValue getResult(Object accumulator) {
                return new ColumnValue.LongValue(((long[]) accumulator)[0]);
            }
        };

        bridge.registerAggregate(sumFn);

        assertThat(bridge.aggregateCount()).isEqualTo(1);
        assertThat(bridge.aggregateNames()).contains("my_sum");

        Object acc = bridge.createAccumulator("my_sum");
        bridge.addInput("my_sum", acc, new Object[]{10L});
        bridge.addInput("my_sum", acc, new Object[]{20L});
        bridge.addInput("my_sum", acc, new Object[]{30L});
        Object result = bridge.getAggregateResult("my_sum", acc);
        assertThat(result).isEqualTo(60L);
    }

    @Test
    void aggregateIsCaseInsensitive() {
        bridge.registerAggregate(countAggregate("MY_COUNT"));
        Object acc = bridge.createAccumulator("my_count");
        assertThat(acc).isNotNull();
    }

    @Test
    void duplicateAggregateRegistrationThrows() {
        bridge.registerAggregate(countAggregate("dup_agg"));
        assertThatThrownBy(() -> bridge.registerAggregate(countAggregate("dup_agg")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("already registered");
    }

    @Test
    void createAccumulatorForUnregisteredThrows() {
        assertThatThrownBy(() -> bridge.createAccumulator("nonexistent"))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("not registered");
    }

    @Test
    void addInputForUnregisteredThrows() {
        assertThatThrownBy(() -> bridge.addInput("nonexistent", new Object(), new Object[]{}))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("not registered");
    }

    @Test
    void getAggregateResultForUnregisteredThrows() {
        assertThatThrownBy(() -> bridge.getAggregateResult("nonexistent", new Object()))
                .isInstanceOf(NativeRuntimeException.class)
                .hasMessageContaining("not registered");
    }

    // ---- Descriptor building ----

    @Test
    void buildDescriptorsEmpty() {
        assertThat(bridge.buildDescriptors()).isEmpty();
    }

    @Test
    void buildDescriptorsIncludesBothTypes() {
        bridge.registerScalar(constantScalar("s1", "val"));
        bridge.registerScalar(constantScalar("s2", "val"));
        bridge.registerAggregate(countAggregate("a1"));

        List<NativeFunctionDescriptor> descriptors = bridge.buildDescriptors();
        assertThat(descriptors).hasSize(3);

        long scalarCount = descriptors.stream()
                .filter(d -> d.functionType() == NativeFunctionType.SCALAR)
                .count();
        long aggCount = descriptors.stream()
                .filter(d -> d.functionType() == NativeFunctionType.AGGREGATE)
                .count();
        assertThat(scalarCount).isEqualTo(2);
        assertThat(aggCount).isEqualTo(1);
    }

    @Test
    void buildDescriptorsAreUnmodifiable() {
        bridge.registerScalar(constantScalar("fn", "val"));
        List<NativeFunctionDescriptor> descriptors = bridge.buildDescriptors();
        assertThatThrownBy(() -> descriptors.add(new NativeFunctionDescriptor(
                "x", "INT", List.of(),
                NativeFunctionType.SCALAR, true)))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    // ---- Query methods ----

    @Test
    void getScalarReturnsRegisteredFunction() {
        ScalarFunction fn = constantScalar("lookup_me", "found");
        bridge.registerScalar(fn);
        assertThat(bridge.getScalar("lookup_me")).isSameAs(fn);
        assertThat(bridge.getScalar("LOOKUP_ME")).isSameAs(fn);
    }

    @Test
    void getScalarReturnsNullForUnregistered() {
        assertThat(bridge.getScalar("missing")).isNull();
    }

    @Test
    void getAggregateReturnsRegisteredFunction() {
        AggregateFunction fn = countAggregate("agg_lookup");
        bridge.registerAggregate(fn);
        assertThat(bridge.getAggregate("agg_lookup")).isSameAs(fn);
    }

    @Test
    void getAggregateReturnsNullForUnregistered() {
        assertThat(bridge.getAggregate("missing")).isNull();
    }

    // ---- Null argument validation ----

    @Test
    void registerNullScalarThrows() {
        assertThatThrownBy(() -> bridge.registerScalar(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void registerNullAggregateThrows() {
        assertThatThrownBy(() -> bridge.registerAggregate(null))
                .isInstanceOf(NullPointerException.class);
    }

    // ---- Helper factories ----

    private static ScalarFunction constantScalar(String name, String returnValue) {
        return new ScalarFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata(name, "VARCHAR", List.of());
            }

            @Override
            public ColumnValue invoke(List<ColumnValue> arguments) {
                return new ColumnValue.StringValue(returnValue);
            }
        };
    }

    private static AggregateFunction countAggregate(String name) {
        return new AggregateFunction() {
            @Override
            public FunctionMetadata getMetadata() {
                return new FunctionMetadata(name, "BIGINT", List.of());
            }

            @Override
            public Object createAccumulator() {
                return new long[]{0L};
            }

            @Override
            public void addInput(Object accumulator, List<ColumnValue> arguments) {
                ((long[]) accumulator)[0]++;
            }

            @Override
            public ColumnValue getResult(Object accumulator) {
                return new ColumnValue.LongValue(((long[]) accumulator)[0]);
            }
        };
    }
}
