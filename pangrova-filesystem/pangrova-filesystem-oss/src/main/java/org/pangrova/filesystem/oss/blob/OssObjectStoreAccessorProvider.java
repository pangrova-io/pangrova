package org.pangrova.filesystem.oss.blob;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.OSSClient;
import com.aliyun.sdk.service.oss2.credentials.CredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.EnvironmentVariableCredentialsProvider;
import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.profile.StorageProfile;

/** Owns versioned OSS file-plane clients keyed by complete immutable storage profiles. */
public final class OssObjectStoreAccessorProvider implements ObjectStoreAccessorProvider {
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration READ_TIMEOUT = Duration.ofSeconds(30);
    private final CredentialsProvider defaultCredentials;
    private final SSLContext tlsContext;
    private final Map<StorageProfile, Entry> entries = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock();
    private final CompletableFuture<Void> closedResult = new CompletableFuture<>();
    private boolean closed;

    /** Worker-local environment credentials; no discovery or external calls at construction. */
    public OssObjectStoreAccessorProvider() {
        this(new EnvironmentVariableCredentialsProvider(), null);
    }

    /** Builds a provider with explicit credentials from the profile; no environment fallback. */
    public static OssObjectStoreAccessorProvider explicit(StorageProfile profile) {
        return explicit(profile, null);
    }

    private static OssObjectStoreAccessorProvider explicit(StorageProfile profile, SSLContext tlsContext) {
        var explicit = OssExplicitCredentials.require(profile);
        var credentials = explicit.session()
                ? new StaticCredentialsProvider(explicit.accessKey(), explicit.secretKey(), explicit.token())
                : new StaticCredentialsProvider(explicit.accessKey(), explicit.secretKey());
        return new OssObjectStoreAccessorProvider(credentials, tlsContext);
    }

    @Override
    public ObjectStoreAccessorProvider openExplicitScope(StorageProfile profile) {
        if (profile.type() != storageType()) throw new IllegalArgumentException("Expected an explicit OSS profile");
        return explicit(profile, tlsContext);
    }

    /** Borrows caller credentials and TLS trust; only the provider's SDK clients are owned. */
    public OssObjectStoreAccessorProvider(CredentialsProvider credentials, SSLContext tlsContext) {
        this.defaultCredentials = Objects.requireNonNull(credentials, "credentials");
        this.tlsContext = tlsContext;
    }

    @Override
    public StorageType storageType() { return StorageType.OSS; }

    @Override
    public ObjectStoreAccessor accessor(StorageProfile profile) {
        var lock = lifecycle.readLock();
        lock.lock();
        try {
            if (closed) throw new IllegalStateException("OSS provider is closed");
            return entries.computeIfAbsent(profile, this::create).accessor();
        } finally {
            lock.unlock();
        }
    }

    private Entry create(StorageProfile profile) {
        if (profile.type() != StorageType.OSS) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED, "Expected OSS profile");
        }
        var encryption = new OssBlobStorage.Encryption(profile.options().getOrDefault("sse-type", "AES256"),
                profile.options().getOrDefault("sse-kms-key-id", ""));
        String prefix = profile.prefix().endsWith("/")
                ? profile.prefix().substring(0, profile.prefix().length() - 1) : profile.prefix();
        var settings = new OssBlobStorage.Settings(profile.bucket(), profile.region(), URI.create(profile.endpoint()),
                prefix, encryption, profile.addressingMode(), CONNECT_TIMEOUT, READ_TIMEOUT);
        var credentials = credentials(profile);
        var initial = credentials.getCredentials();
        if (initial == null || !initial.hasKeys()) {
            throw new PangrovaException(PangrovaErrorCode.FILE_STORAGE_NOT_CONFIGURED, "OSS credentials required");
        }
        var client = OssBlobStorage.buildClient(settings, credentials, tlsContext);
        return new Entry(client, new OssObjectStoreAccessor(client, profile, encryption));
    }

    private CredentialsProvider credentials(StorageProfile profile) {
        if (profile.credentials().isEmpty()) return defaultCredentials::getCredentials;
        var explicit = OssExplicitCredentials.require(profile);
        return explicit.session()
                ? new StaticCredentialsProvider(explicit.accessKey(), explicit.secretKey(), explicit.token())
                : new StaticCredentialsProvider(explicit.accessKey(), explicit.secretKey());
    }

    @Override
    public void close() {
        List<Entry> owned = null;
        var lock = lifecycle.writeLock();
        lock.lock();
        try {
            if (!closed) {
                closed = true;
                owned = new ArrayList<>(entries.values());
                entries.clear();
            }
        } finally {
            lock.unlock();
        }
        if (owned != null) {
            try {
                Throwable problem = null;
                for (var entry : owned) {
                    try {
                        entry.client().close();
                    } catch (Exception | Error failure) {
                        if (problem == null) {
                            problem = failure;
                        } else if (problem != failure) {
                            problem.addSuppressed(failure);
                        }
                    }
                }
                if (problem == null) closedResult.complete(null);
                else closedResult.completeExceptionally(problem);
            } catch (RuntimeException | Error failure) {
                closedResult.completeExceptionally(failure);
            }
        }
        try {
            closedResult.join();
        } catch (java.util.concurrent.CompletionException failure) {
            if (failure.getCause() instanceof Error cause) throw cause;
            throw new IllegalStateException("OSS provider cleanup failed", failure.getCause());
        }
    }

    private record Entry(OSSClient client, ObjectStoreAccessor accessor) {}
}
