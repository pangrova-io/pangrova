package org.pangrova.worker.bootstrap.config;

import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.worker.cache.NativeCacheConfig;

import org.pangrova.observability.sdk.config.ObservabilityConfig;

import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.nio.file.Path;
import java.util.Optional;

/**
 * Immutable deployment configuration for the Worker bootstrap sequence.
 *
 * <p><b>coordinatorUrl</b>: In multi-coordinator deployments, this should point to the
 * load-balancer VIP (e.g. {@code http://coordinator-lb:8080}), not a single coordinator instance.
 * Task status reports sent by {@code RemoteTaskStatusReporter} are idempotent (keyed by taskId +
 * reportSequence), so routing through a load balancer is safe and ensures reports reach a surviving
 * coordinator after failover.</p>
 *
 * <p><b>httpHost vs advertisedHost</b>: {@code httpHost} ({@code worker.host}) is a <em>bind</em>
 * address and defaults to the wildcard {@code 0.0.0.0}. {@code advertisedHost} ({@code
 * worker.advertised-host}) is the address the coordinator uses to reach this worker.
 * {@code shuffleAdvertisedHost} may select a separate route for peer-to-peer Native
 * Flight shuffle, and defaults to {@code advertisedHost}. Never advertise a wildcard
 * bind address — see {@code
 * WorkerHttpBootstrap#resolveAdvertisedHost}.</p>
 */
public record WorkerBootstrapConfig(
        String workerId,
        int httpPort,
        int transportPort,
        String coordinatorUrl,
        long heartbeatIntervalMs,
        boolean observabilityEnabled,
        ObservabilityConfig observabilityBootstrapConfig,
        ResourceConfig resourceConfig,
        int resultRetentionSeconds,
        boolean cdcEnabled,
        RegistrationRetryConfig registrationRetryConfig,
        String httpHost,
        String internalAuthSecret,
        ShuffleMode shuffleMode,
        CacheConfig cacheConfig,
        String advertisedHost,
        String shuffleAdvertisedHost,
        NativeFunctionConfig nativeFunctionConfig,
        TransportSecurityConfig transportSecurityConfig,
        String admissionStateDirectory,
        Optional<Path> pluginDirectory,
        FileStorageConfig fileStorageConfig) {
    /** Uses only the bundled connector factories. */
    public WorkerBootstrapConfig(
            String workerId,
            int httpPort,
            int transportPort,
            String coordinatorUrl,
            long heartbeatIntervalMs,
            boolean observabilityEnabled,
            ObservabilityConfig observabilityBootstrapConfig,
            ResourceConfig resourceConfig,
            int resultRetentionSeconds,
            boolean cdcEnabled,
            RegistrationRetryConfig registrationRetryConfig,
            String httpHost,
            String internalAuthSecret,
            ShuffleMode shuffleMode,
            CacheConfig cacheConfig,
            String advertisedHost,
            String shuffleAdvertisedHost,
            NativeFunctionConfig nativeFunctionConfig,
            TransportSecurityConfig transportSecurityConfig,
            String admissionStateDirectory,
            FileStorageConfig fileStorageConfig) {
        this(
                workerId, httpPort, transportPort, coordinatorUrl,
                heartbeatIntervalMs, observabilityEnabled, observabilityBootstrapConfig, resourceConfig,
                resultRetentionSeconds, cdcEnabled, registrationRetryConfig, httpHost,
                internalAuthSecret, shuffleMode, cacheConfig, advertisedHost,
                shuffleAdvertisedHost, nativeFunctionConfig, transportSecurityConfig, admissionStateDirectory,
                Optional.empty(), fileStorageConfig);
    }

    private static final int MAX_TCP_PORT = 65_535;

    public static final long DEFAULT_HEARTBEAT_INTERVAL_MS = 5_000;
    public static final int DEFAULT_RESULT_RETENTION_SECONDS = 300;

    public WorkerBootstrapConfig {
        java.util.Objects.requireNonNull(pluginDirectory, "pluginDirectory");
        java.util.Objects.requireNonNull(fileStorageConfig, "fileStorageConfig");
        checkWorkerId(workerId);
        if (admissionStateDirectory == null || admissionStateDirectory.isBlank()) {
            throw new IllegalArgumentException("admissionStateDirectory must not be blank");
        }
        checkPort(httpPort, "httpPort");
        checkPort(transportPort, "transportPort");
        resourceConfig = orDefault(resourceConfig, ResourceConfig.defaults());
        if (resultRetentionSeconds <= 0) {
            resultRetentionSeconds = DEFAULT_RESULT_RETENTION_SECONDS;
        }
        registrationRetryConfig =
                orDefault(registrationRetryConfig, RegistrationRetryConfig.defaults());
        shuffleMode = orDefault(shuffleMode, ShuffleMode.NATIVE);
        cacheConfig = orDefault(cacheConfig, CacheConfig.defaults());
        nativeFunctionConfig = orDefault(nativeFunctionConfig, NativeFunctionConfig.DEFAULT);
        if (nativeFunctionConfig.configForPlugin("ai-inference").keySet().stream()
                .anyMatch(FileStorageConfig::isStorageProperty)) {
            throw new IllegalArgumentException("Native function FILE storage must use shared FileStorageConfig");
        }
        transportSecurityConfig =
                orDefault(transportSecurityConfig, TransportSecurityConfig.disabled());
        if (shuffleAdvertisedHost == null || shuffleAdvertisedHost.isBlank()) {
            shuffleAdvertisedHost = advertisedHost;
        } else {
            shuffleAdvertisedHost = shuffleAdvertisedHost.trim();
        }
    }

    /** Resolves the actual function consumer view from the one shared FILE storage configuration. */
    public NativeFunctionConfig nativeFunctionConfigWithStorage() {
        var provider = fileStorageConfig.providerProperties();
        if (!nativeFunctionConfig.autoRegister() || provider.isEmpty()) {
            return nativeFunctionConfig;
        }
        var plugins = new java.util.LinkedHashMap<>(nativeFunctionConfig.pluginConfigs());
        var ai = new java.util.LinkedHashMap<>(nativeFunctionConfig.configForPlugin("ai-inference"));
        ai.putAll(provider);
        plugins.put("ai-inference", java.util.Map.copyOf(ai));
        return new NativeFunctionConfig(true, plugins);
    }

    private static void checkWorkerId(String workerId) {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }
    }

    private static void checkPort(int port, String name) {
        if (port < 0 || port > MAX_TCP_PORT) {
            throw new IllegalArgumentException(name + " must be in [0, 65535]");
        }
    }

    private static <T> T orDefault(T value, T fallback) {
        return value != null ? value : fallback;
    }

    /** Returns a configuration populated with default values for the given worker id. */
    public static WorkerBootstrapConfig withDefaults(String workerId) {
        return new WorkerBootstrapConfig(
                workerId,
                0,
                0,
                null,
                DEFAULT_HEARTBEAT_INTERVAL_MS,
                false,
                null,
                ResourceConfig.defaults(),
                DEFAULT_RESULT_RETENTION_SECONDS,
                false,
                null,
                null,
                null,
                ShuffleMode.NATIVE,
                null,
                null,
                null,
                NativeFunctionConfig.DEFAULT,
                TransportSecurityConfig.disabled(), "data/worker-admission",
                FileStorageConfig.unconfigured());
    }

    /** Mutual-TLS configuration for Native shuffle and result transport. */
    public record TransportSecurityConfig(
            boolean enabled,
            String certificateChainPath,
            String privateKeyPath,
            String rootCaPath,
            String tlsIdentity,
            int copyTaskTlsPort, int fileCustodyTlsPort) {
        public TransportSecurityConfig(boolean enabled, String certificateChainPath, String privateKeyPath,
                String rootCaPath, String tlsIdentity, int copyTaskTlsPort) {
            this(enabled, certificateChainPath, privateKeyPath, rootCaPath, tlsIdentity, copyTaskTlsPort, 0);
        }
        private static final int MAX_TCP_PORT = 65535;

        public TransportSecurityConfig(boolean enabled, String certificateChainPath,
                                       String privateKeyPath, String rootCaPath,
                                       String tlsIdentity) {
            this(enabled, certificateChainPath, privateKeyPath, rootCaPath,
                    tlsIdentity, 0);
        }

        public TransportSecurityConfig {
            certificateChainPath = normalize(certificateChainPath);
            privateKeyPath = normalize(privateKeyPath);
            rootCaPath = normalize(rootCaPath);
            tlsIdentity = normalize(tlsIdentity);
            if (fileCustodyTlsPort < 0 || fileCustodyTlsPort > MAX_TCP_PORT || (!enabled && fileCustodyTlsPort != 0)) {
                throw new IllegalArgumentException("Task custody requires a configured private mTLS port");
            }
            if (copyTaskTlsPort < 0 || copyTaskTlsPort > MAX_TCP_PORT) {
                throw new IllegalArgumentException("COPY task TLS port must be in [0, 65535]");
            }
            if (!enabled && copyTaskTlsPort != 0) {
                throw new IllegalArgumentException("COPY task TLS port requires transport TLS");
            }
            checkDisabledConfiguration(
                    enabled, certificateChainPath, privateKeyPath, rootCaPath, tlsIdentity);
            checkEnabledConfiguration(
                    enabled, certificateChainPath, privateKeyPath, rootCaPath, tlsIdentity);
        }

        public static TransportSecurityConfig disabled() {
            return new TransportSecurityConfig(false, "", "", "", "", 0);
        }

        private static String normalize(String value) {
            return value == null ? "" : value.trim();
        }

        private static void checkDisabledConfiguration(
                boolean enabled,
                String certificateChainPath,
                String privateKeyPath,
                String rootCaPath,
                String tlsIdentity) {
            if (!enabled
                    && hasAnyValue(certificateChainPath, privateKeyPath, rootCaPath, tlsIdentity)) {
                throw new IllegalArgumentException("transport TLS settings require enabled=true");
            }
        }

        private static void checkEnabledConfiguration(
                boolean enabled,
                String certificateChainPath,
                String privateKeyPath,
                String rootCaPath,
                String tlsIdentity) {
            if (enabled
                    && hasMissingValue(
                            certificateChainPath, privateKeyPath, rootCaPath, tlsIdentity)) {
                throw new IllegalArgumentException(
                        "enabled transport TLS requires certificate, private key, root CA and identity");
            }
        }

        private static boolean hasAnyValue(
                String first, String second, String third, String fourth) {
            return !first.isEmpty() || !second.isEmpty() || !third.isEmpty() || !fourth.isEmpty();
        }

        private static boolean hasMissingValue(
                String first, String second, String third, String fourth) {
            return first.isEmpty() || second.isEmpty() || third.isEmpty() || fourth.isEmpty();
        }
    }

    /** Selected Worker-side implementation and only its own configuration properties. */
    public record ShuffleProvider(String id, java.util.Map<String, String> properties) {
        public ShuffleProvider {
            if (id == null || !id.matches("[a-z][a-z0-9-]*")) {
                throw new IllegalArgumentException("Invalid Worker shuffle provider ID");
            }
            properties = java.util.Map.copyOf(properties);
        }

        @Override public String toString() {
            return "ShuffleProvider[id=" + id + ", configuredProperties=" + properties.keySet() + "]";
        }
    }

    /** Resource allocation parameters for Worker runtime. */
    public record ResourceConfig(
            long memoryBudgetBytes,
            long systemReservedBytes,
            int queryThreads,
            int ioThreads,
            int schedulerThreads,
            String spillDirectory,
            long nodeMemoryBytes,
            double pressureThresholdLow,
            double pressureThresholdMedium,
            double pressureThresholdHigh,
            double pressureThresholdCritical,
            long shuffleRetentionBytes,
            long shuffleTransitBytes,
            long shuffleSpillBytes,
            int shuffleSpillFiles,
            String shuffleSpillDirectory,
            org.pangrova.shuffle.api.worker.ShuffleChannelLimits
                    shuffleChannelLimits, ShuffleProvider shuffleProvider) {

        public static final long DEFAULT_MEMORY_BUDGET = 512L * 1024 * 1024;
        public static final long DEFAULT_SYSTEM_RESERVED = 64L * 1024 * 1024;
        public static final long DEFAULT_NODE_MEMORY = 1024L * 1024 * 1024;
        public static final long DEFAULT_SHUFFLE_RETENTION = 16L * 1024 * 1024;
        public static final long DEFAULT_SHUFFLE_TRANSIT = 16L * 1024 * 1024;
        public static final long DEFAULT_SHUFFLE_SPILL = 1024L * 1024 * 1024;
        public static final int DEFAULT_SHUFFLE_SPILL_FILES = 256;

        /** Default memory-pressure thresholds (percent) for each escalation level. */
        public static final double DEFAULT_PRESSURE_THRESHOLD_LOW = 50.0;

        public static final double DEFAULT_PRESSURE_THRESHOLD_MEDIUM = 70.0;
        public static final double DEFAULT_PRESSURE_THRESHOLD_HIGH = 85.0;
        public static final double DEFAULT_PRESSURE_THRESHOLD_CRITICAL = 95.0;

        /** Validates Worker memory, thread and pressure-threshold settings. */
        public ResourceConfig(
                long memoryBudgetBytes,
            long systemReservedBytes,
            int queryThreads,
            int ioThreads,
            int schedulerThreads,
            String spillDirectory,
            long nodeMemoryBytes,
            double pressureThresholdLow,
            double pressureThresholdMedium,
            double pressureThresholdHigh,
            double pressureThresholdCritical,
            long shuffleRetentionBytes,
            long shuffleTransitBytes,
            long shuffleSpillBytes,
            int shuffleSpillFiles,
            String shuffleSpillDirectory,
            org.pangrova.shuffle.api.worker.ShuffleChannelLimits
                    shuffleChannelLimits) {
            this(memoryBudgetBytes, systemReservedBytes, queryThreads, ioThreads, schedulerThreads, spillDirectory,
                    nodeMemoryBytes, pressureThresholdLow, pressureThresholdMedium, pressureThresholdHigh,
                    pressureThresholdCritical, shuffleRetentionBytes, shuffleTransitBytes, shuffleSpillBytes,
                    shuffleSpillFiles, shuffleSpillDirectory, shuffleChannelLimits,
                    new ShuffleProvider(org.pangrova.config.constants.WorkerOptions.SHUFFLE_PROVIDER.defaultValue(),
                            java.util.Map.of()));
        }

        public ResourceConfig {
            java.util.Objects.requireNonNull(shuffleProvider, "shuffleProvider");
            java.util.Objects.requireNonNull(shuffleChannelLimits, "shuffleChannelLimits");
            if (nodeMemoryBytes <= 0) {
                nodeMemoryBytes = DEFAULT_NODE_MEMORY;
            }
            if (shuffleRetentionBytes <= 0
                    || shuffleTransitBytes < 3L * 4 * 1024 * 1024 + 64 * 1024
                    || shuffleSpillBytes <= 0
                    || shuffleSpillFiles <= 0) {
                throw new IllegalArgumentException(
                        "Shuffle service quotas must be positive and transit must fit a 4 MiB batch");
            }
        }

        /** Returns a resource configuration populated with default values. */
        public static ResourceConfig defaults() {
            return new ResourceConfig(
                    DEFAULT_MEMORY_BUDGET,
                    DEFAULT_SYSTEM_RESERVED,
                    4,
                    2,
                    1,
                    org.pangrova.config.constants.WorkerOptions.SPILL_DIRECTORY.defaultValue(),
                    DEFAULT_NODE_MEMORY,
                    DEFAULT_PRESSURE_THRESHOLD_LOW,
                    DEFAULT_PRESSURE_THRESHOLD_MEDIUM,
                    DEFAULT_PRESSURE_THRESHOLD_HIGH,
                    DEFAULT_PRESSURE_THRESHOLD_CRITICAL,
                    DEFAULT_SHUFFLE_RETENTION,
                    DEFAULT_SHUFFLE_TRANSIT,
                    DEFAULT_SHUFFLE_SPILL,
                    DEFAULT_SHUFFLE_SPILL_FILES,
                    null,
                    new org.pangrova.shuffle.api.worker.ShuffleChannelLimits(
                            org.pangrova.config.constants.WorkerOptions.SHUFFLE_CLIENT_MAX_OWNED_CHANNELS
                                    .defaultValue(),
                            org.pangrova.config.constants.WorkerOptions
                                    .SHUFFLE_CLIENT_MAX_OWNED_CHANNELS_PER_ENDPOINT
                                    .defaultValue()));
        }
    }

    /** Retry parameters for Worker → Coordinator registration with exponential backoff. */
    public record RegistrationRetryConfig(
            int maxAttempts, long initialBackoffMs, long maxBackoffMs) {

        public static final int DEFAULT_MAX_ATTEMPTS = 5;
        public static final long DEFAULT_INITIAL_BACKOFF_MS = 1_000;
        public static final long DEFAULT_MAX_BACKOFF_MS = 30_000;

        public RegistrationRetryConfig {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be >= 1");
            }
            if (initialBackoffMs <= 0) {
                throw new IllegalArgumentException("initialBackoffMs must be > 0");
            }
            if (maxBackoffMs < initialBackoffMs) {
                throw new IllegalArgumentException("maxBackoffMs must be >= initialBackoffMs");
            }
        }

        public static RegistrationRetryConfig defaults() {
            return new RegistrationRetryConfig(
                    DEFAULT_MAX_ATTEMPTS, DEFAULT_INITIAL_BACKOFF_MS, DEFAULT_MAX_BACKOFF_MS);
        }
    }

    /**
     * Native async data cache parameters (native engine in-memory + optional SSD cache). Disabled
     * by default; enable in production on nodes with local NVMe storage.
     */
    public record CacheConfig(
            boolean enabled,
            long memoryCacheBytes,
            String ssdCachePath,
            long ssdCacheBytes,
            int ssdShards,
            long checkpointIntervalBytes,
            String artifactCachePath,
            long artifactCacheBytes,
            long artifactTenantBytes,
            long artifactIndexMemoryBytes) {

        public CacheConfig {
            if (ssdCachePath == null) {
                ssdCachePath = "/dev/null";
            }
            if (artifactCachePath == null) {
                artifactCachePath = "/dev/null";
            }
            checkMemoryConfiguration(enabled, memoryCacheBytes, ssdShards);
            checkCheckpointInterval(checkpointIntervalBytes);
            if (artifactTenantBytes < 0 || artifactTenantBytes > artifactCacheBytes) {
                throw new IllegalArgumentException("artifactTenantBytes must be between zero and artifactCacheBytes");
            }
            checkArtifactConfiguration(
                    enabled, artifactCachePath, artifactCacheBytes, artifactIndexMemoryBytes);
            if (enabled) {
                NativeCacheConfig.validateSsd(ssdCachePath, ssdCacheBytes, ssdShards, checkpointIntervalBytes);
            }
        }

        public static CacheConfig defaults() {
            return new CacheConfig(false, 0, "/dev/null", 0, 1, 0, "/dev/null", 0, 0, 0);
        }

        private static void checkMemoryConfiguration(
                boolean enabled, long memoryCacheBytes, int ssdShards) {
            if (enabled && memoryCacheBytes <= 0) {
                throw new IllegalArgumentException(
                        "memoryCacheBytes must be positive when cache is enabled");
            }
            if (enabled && ssdShards <= 0) {
                throw new IllegalArgumentException(
                        "ssdShards must be positive when cache is enabled");
            }
        }

        private static void checkCheckpointInterval(long checkpointIntervalBytes) {
            if (checkpointIntervalBytes < 0) {
                throw new IllegalArgumentException("checkpointIntervalBytes must be non-negative");
            }
        }

        private static void checkArtifactConfiguration(
                boolean enabled,
                String artifactCachePath,
                long artifactCacheBytes,
                long artifactIndexMemoryBytes) {
            if (enabled && artifactCachePath.isBlank()) {
                throw new IllegalArgumentException(
                        "artifactCachePath must not be blank when cache is enabled");
            }
            if (enabled && artifactCacheBytes <= 0) {
                throw new IllegalArgumentException(
                        "artifactCacheBytes must be positive when cache is enabled");
            }
            if (enabled && artifactIndexMemoryBytes <= 0) {
                throw new IllegalArgumentException(
                        "artifactIndexMemoryBytes must be positive when cache is enabled");
            }
        }
    }
}
