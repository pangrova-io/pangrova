package org.pangrova.filesystem.oss.client;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageAddressingMode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.profile.StorageProfile;

/** Provider-local SDK setup. Both FILE and object owners close their own client. */
public final class OssSdkClients {
    private static final ThreadLocal<Consumer<Runnable>> OPENING_READ_ABORT = new ThreadLocal<>();
    private static final ThreadLocal<ExactDeadline> EXACT_DEADLINE = new ThreadLocal<>();
    private static final Duration MAX_CONTROL_BUDGET = Duration.ofMillis(Integer.MAX_VALUE);
    private static final Set<String> KEYS = Set.of("access-key-id", "secret-access-key", "session-token");

    private OssSdkClients() {}

    /** Constructs one SDK client with bounded transport; the caller owns its close. */
    public static OSSClient open(OssStorageSettings settings, CredentialsProvider credentials, SSLContext tlsContext) {
        Objects.requireNonNull(settings, "settings");
        var transport = new OssHttpTransport(settings, tlsContext);
        try {
            return OSSClient.newBuilder().region(settings.region()).endpoint(settings.endpoint().toString())
                    .usePathStyle(settings.pathStyleAccess())
                    .useCName(settings.addressingMode() == StorageAddressingMode.CNAME).retryMaxAttempts(1)
                    .credentialsProvider(credentials).httpClient(transport).build();
        } catch (RuntimeException | Error failure) {
            try {
                transport.close();
            } catch (RuntimeException | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /**
     * Exposes only the current synchronous GET's abort handle, without changing its SDK route.
     * @param binder accepts the in-progress request abort action
     * @param get synchronous SDK call returning the streaming response
     * @param <T> SDK result type
     * @return the SDK result
     */
    public static <T> T withOpeningReadAbort(Consumer<Runnable> binder, Supplier<T> get) {
        Objects.requireNonNull(binder, "opening read abort binder");
        if (OPENING_READ_ABORT.get() != null) throw new IllegalStateException("Nested OSS read abort binding");
        OPENING_READ_ABORT.set(binder);
        try {
            return get.get();
        } finally {
            OPENING_READ_ABORT.remove();
        }
    }

    static void bindOpeningReadAbort(Runnable abort) {
        var binder = OPENING_READ_ABORT.get();
        if (binder != null) binder.accept(abort);
    }

    enum DeadlinePurpose { RETENTION, RETENTION_EXTENSION, RESERVED_STAT, RESERVED_PUT, BUCKET_RETENTION, RANGE_OPEN }

    /** One original absolute budget for the exact version HEAD and retention GET only. */
    public static <T> T withImmutableRetentionDeadline(Duration budget, Supplier<T> operation) {
        return withExactDeadline(budget, DeadlinePurpose.RETENTION, operation);
    }

    /** One original deadline for exact version retention read, single extension and readback only. */
    public static <T> T withImmutableRetentionExtensionDeadline(Duration budget, Supplier<T> operation) {
        return withExactDeadline(budget, DeadlinePurpose.RETENTION_EXTENSION, operation);
    }

    /** Bounded original acknowledged version HEAD with encryption evidence. */
    public static <T> T withReservedStatDeadline(Duration budget, Supplier<T> operation) {
        return withExactDeadline(budget, DeadlinePurpose.RESERVED_STAT, operation);
    }

    /** Current exact bucket versioning and object-level retention GET only. */
    public static <T> T withBucketRetentionDeadline(Duration budget, Supplier<T> operation) {
        return withExactDeadline(budget, DeadlinePurpose.BUCKET_RETENTION, operation);
    }

    /** Bounded original bucket versioning preflight and single reservation PUT only. */
    public static <T> T withReservedPutDeadline(Duration budget, Supplier<T> operation) {
        return withExactDeadline(budget, DeadlinePurpose.RESERVED_PUT, operation);
    }

    /** Bound the exact range header/open only. The original caller owns body cancellation. */
    public static java.io.InputStream withExactRangeOpenDeadline(Duration budget,
            Supplier<java.io.InputStream> operation) {
        beginDeadline(budget, DeadlinePurpose.RANGE_OPEN);
        java.io.InputStream stream = null;
        try {
            remainingDeadlineNanos();
            stream = operation.get();
            remainingDeadlineNanos();
            return stream;
        } catch (RuntimeException | Error failure) {
            if (stream != null) {
                try {
                    stream.close();
                } catch (java.io.IOException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        } finally {
            EXACT_DEADLINE.remove();
        }
    }

    private static <T> T withExactDeadline(Duration budget, DeadlinePurpose purpose, Supplier<T> operation) {
        Objects.requireNonNull(operation, "original exact provider operation");
        beginDeadline(budget, purpose);
        try {
            remainingDeadlineNanos();
            T result = operation.get();
            remainingDeadlineNanos();
            return result;
        } finally {
            EXACT_DEADLINE.remove();
        }
    }

    private static void beginDeadline(Duration budget, DeadlinePurpose purpose) {
        if (budget == null || budget.isZero() || budget.isNegative()
                || budget.compareTo(MAX_CONTROL_BUDGET) > 0) {
            throw new IllegalArgumentException("Exact OSS provider call requires a positive bounded budget");
        }
        if (EXACT_DEADLINE.get() != null) throw new IllegalStateException("Nested OSS provider deadline");
        EXACT_DEADLINE.set(new ExactDeadline(System.nanoTime(), budget.toNanos(), purpose));
    }

    static DeadlinePurpose deadlinePurpose() {
        var deadline = EXACT_DEADLINE.get();
        if (deadline == null) throw new IllegalStateException("No exact OSS deadline");
        return deadline.purpose();
    }

    static OptionalLong remainingDeadlineNanos() {
        var deadline = EXACT_DEADLINE.get();
        if (deadline == null) return OptionalLong.empty();
        long remaining = deadline.budgetNanos() - (System.nanoTime() - deadline.openedAt());
        if (remaining <= 0) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_UNAVAILABLE,
                    "Exact OSS provider deadline expired");
        }
        return OptionalLong.of(remaining);
    }

    private record ExactDeadline(long openedAt, long budgetNanos, DeadlinePurpose purpose) {}

    /** Resolves only the explicit credentials from this profile; never falls back to the environment. */
    public static CredentialsProvider explicitCredentials(StorageProfile profile) {
        requireExplicitCredentials(profile);
        return !blank(profile.sessionToken())
                ? new StaticCredentialsProvider(
                        profile.accessKeyId(), profile.secretAccessKey(), profile.sessionToken())
                : new StaticCredentialsProvider(profile.accessKeyId(), profile.secretAccessKey());
    }

    /** Checks the same explicit profile for both the v1 format supplier and the v2 object owner. */
    public static void requireExplicitCredentials(StorageProfile profile) {
        if (profile.type() != StorageType.OSS || !KEYS.containsAll(profile.credentials().keySet())
                || blank(profile.accessKeyId()) || blank(profile.secretAccessKey())) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED, "Incomplete OSS credentials");
        }
    }

    private static boolean blank(String value) { return value == null || value.isBlank(); }
}
