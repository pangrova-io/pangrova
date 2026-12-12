package org.pangrova.cache.redis;

import org.pangrova.cache.api.CacheStore;
import org.pangrova.cache.api.CacheStoreFactory;
import redis.clients.jedis.ConnectionPoolConfig;
import redis.clients.jedis.JedisPooled;

import java.net.URI;
import java.util.Map;
import java.util.Set;

public final class RedisCacheStoreFactory implements CacheStoreFactory {
    private static final Set<String> SETTINGS =
            Set.of("url", "namespace", "max-value-bytes", "max-inflight-value-bytes");
    private static final int DEFAULT_MAX_VALUE_BYTES = 64 * 1024 * 1024;

    @Override public String id() { return "redis"; }
    @Override public int apiVersion() { return API_VERSION; }

    @Override public CacheStore open(Map<String, String> settings) {
        if (!settings.keySet().containsAll(Set.of("url", "namespace"))
                || !SETTINGS.containsAll(settings.keySet())) {
            throw new IllegalArgumentException("Redis cache requires url and namespace");
        }
        int maxValueBytes = Integer.parseInt(settings.getOrDefault("max-value-bytes",
                Integer.toString(DEFAULT_MAX_VALUE_BYTES)));
        if (maxValueBytes < 1) throw new IllegalArgumentException("Redis max-value-bytes must be positive");
        final URI url;
        try {
            url = URI.create(settings.get("url"));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid Redis cache URL");
        }
        if (!("redis".equals(url.getScheme()) || "rediss".equals(url.getScheme())) || url.getHost() == null) {
            throw new IllegalArgumentException("Redis cache URL requires redis or rediss and a host");
        }
        var namespace = settings.get("namespace");
        if (namespace.isBlank()) throw new IllegalArgumentException("Redis cache namespace must be nonblank");
        var client = new JedisPooled(poolConfig(maxValueBytes, settings.get("max-inflight-value-bytes")), url);
        try {
            if (!"PONG".equals(client.ping())) throw new IllegalStateException("Redis cache did not acknowledge PING");
            return new RedisCacheStore(client, namespace, maxValueBytes);
        } catch (RuntimeException failure) {
            try {
                client.close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Every borrowed connection can transfer at most one capped value in a cache command. */
    static ConnectionPoolConfig poolConfig(int maxValueBytes, String configuredBudget) {
        var pool = new ConnectionPoolConfig();
        if (configuredBudget != null) {
            long budget = Long.parseLong(configuredBudget);
            if (budget < maxValueBytes) {
                throw new IllegalArgumentException("Redis max-inflight-value-bytes must accommodate max-value-bytes");
            }
            int connections = (int) Math.min(pool.getMaxTotal(), budget / maxValueBytes);
            pool.setMaxTotal(connections);
            pool.setMaxIdle(Math.min(connections, pool.getMaxIdle()));
        }
        return pool;
    }
}
