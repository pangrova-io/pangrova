package org.pangrova.cache.redis;

import org.pangrova.cache.api.CacheKey;
import org.pangrova.cache.api.CacheLookup;
import org.pangrova.cache.api.CacheStore;
import redis.clients.jedis.JedisPooled;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Standalone Redis. Lua captures both fences and a value atomically; stale payloads expire by TTL. */
final class RedisCacheStore implements CacheStore {
    private static final String READ = """
            local group = redis.call('GET', KEYS[1])
            if not group then group = ARGV[1]; redis.call('SET', KEYS[1], group) end
            local entry = redis.call('GET', KEYS[2])
            if not entry then entry = ARGV[2]; redis.call('SET', KEYS[2], entry) end
            redis.call('PEXPIRE', KEYS[1], math.max(redis.call('PTTL', KEYS[1]), 3600000))
            redis.call('PEXPIRE', KEYS[2], math.max(redis.call('PTTL', KEYS[2]), 3600000))
            local key = KEYS[3] .. ':' .. group .. ':' .. entry
            if redis.call('STRLEN', key) > tonumber(ARGV[3]) then return {group, entry, false} end
            return {group, entry, redis.call('GET', key)}
            """;
    private static final String PUT = """
            if redis.call('GET', KEYS[1]) ~= ARGV[1] or redis.call('GET', KEYS[2]) ~= ARGV[2] then return 0 end
            local key = KEYS[3] .. ':' .. ARGV[1] .. ':' .. ARGV[2]
            if not ARGV[4] then redis.call('DEL', key); return 1 end
            redis.call('PEXPIRE', KEYS[1], math.max(redis.call('PTTL', KEYS[1]), tonumber(ARGV[3])))
            redis.call('PEXPIRE', KEYS[2], math.max(redis.call('PTTL', KEYS[2]), tonumber(ARGV[3])))
            redis.call('PSETEX', key, ARGV[3], ARGV[4])
            return 1
            """;
    private static final int UTF8_THREE_BYTE_MIN = 0x800;
    private final JedisPooled client;
    private final String namespace;
    private final int maxValueBytes;

    RedisCacheStore(JedisPooled client, String namespace, int maxValueBytes) {
        this.maxValueBytes = maxValueBytes;
        this.client = client;
        this.namespace = "pangrova:metadata:v1:" + encode(namespace) + ':';
    }

    @Override public CacheLookup read(CacheKey key) {
        var result = (List<?>) client.eval(READ, keys(key),
                List.of(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Integer.toString(maxValueBytes)));
        return new CacheLookup(key, (String) result.get(0), (String) result.get(1),
                Optional.ofNullable((String) result.get(2)));
    }

    @Override public boolean putIfCurrent(CacheLookup observed, String value, Duration ttl) {
        long millis = ttl.toMillis();
        if (millis <= 0) throw new IllegalArgumentException("Redis cache TTL must be at least one millisecond");
        // An oversized current fill must unpublish the older value, not transmit the new payload.
        var group = observed.groupGeneration();
        var entry = observed.entryGeneration();
        var expiry = Long.toString(millis);
        var args = fitsUtf8(value, maxValueBytes)
                ? List.of(group, entry, expiry, value) : List.of(group, entry, expiry);
        return Long.valueOf(1).equals(client.eval(PUT, keys(observed.key()), args));
    }

    @Override public void invalidate(String group, String entry) { client.del(entryKey(group, entry)); }
    @Override public void invalidateGroup(String group) { client.del(groupKey(group)); }
    @Override public void close() { client.close(); }

    // Jedis uses UTF-8. Avoid allocating a second, potentially oversized encoded copy just to decide admission.
    static boolean fitsUtf8(String value, int limit) {
        if (value.length() > limit) return false;
        if (value.length() <= limit / 3) return true;
        int remaining = limit;
        for (int i = 0; i < value.length();) {
            int cp = value.codePointAt(i);
            i += Character.charCount(cp);
            if (cp < 0x80 || cp >= Character.MIN_SURROGATE && cp <= Character.MAX_SURROGATE) {
                remaining--; // The Java UTF-8 encoder replaces an unpaired surrogate with one '?' byte.
            } else if (cp < UTF8_THREE_BYTE_MIN) {
                remaining -= 2;
            } else {
                remaining -= cp < Character.MIN_SUPPLEMENTARY_CODE_POINT ? 3 : 4;
            }
            if (remaining < 0) return false;
        }
        return true;
    }

    private List<String> keys(CacheKey key) {
        String entry = entryKey(key.group(), key.entry());
        return List.of(groupKey(key.group()), entry, entry + ":v:" + encode(key.variant()));
    }
    private String entryKey(String group, String entry) { return groupKey(group) + ":e:" + encode(entry); }
    private String groupKey(String group) { return namespace + "g:" + encode(group); }
    private static String encode(String text) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
}
