package org.pangrova.protocol.shuffle.codec;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;

import java.io.ByteArrayOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

/** Canonical metadata tree. One instance is scoped to one authenticated query and immutable domain. */
@Internal
public final class ShuffleEvidencePages {
    private static final int LEAF = 8192;
    private static final int BRANCH = 16;
    private static final int DIGEST = 32;
    private static final int MAX_DEPTH = 3;
    private static final int MAX = 16 * 1024 * 1024;
    private final Set<ByteString> known = new HashSet<>();

    public static ByteString digest(ByteString data) {
        try {
            return ByteString.copyFrom(MessageDigest.getInstance("SHA-256").digest(data.toByteArray()));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 required", unavailable);
        }
    }

    public ByteString stage(ByteString payload, BiConsumer<ByteString, ByteString> sink) {
        if (payload.isEmpty() || payload.size() > MAX) {
            throw new IllegalArgumentException("Shuffle evidence byte budget exceeded");
        }
        var level = new ArrayList<ByteString>();
        for (int first = 0; first < payload.size(); first += LEAF) {
            var leaf = payload.substring(first, Math.min(first + LEAF, payload.size()));
            level.add(put(ByteString.copyFrom(new byte[] {0}).concat(leaf), sink));
        }
        while (level.size() > 1) {
            var parents = new ArrayList<ByteString>();
            for (int index = 0; index < level.size(); index += BRANCH) {
                var children = level.subList(index, Math.min(level.size(), index + BRANCH));
                var prefix = ByteString.copyFrom(new byte[] {1});
                parents.add(put(prefix.concat(ByteString.copyFrom(children)), sink));
            }
            level = parents;
        }
        return level.get(0);
    }

    private ByteString put(ByteString page, BiConsumer<ByteString, ByteString> sink) {
        var key = digest(page);
        if (!known.contains(key)) {
            sink.accept(key, page);
            known.add(key);
        }
        return key;
    }

    public ByteString read(ByteString root, Function<ByteString, ByteString> source) {
        var output = new ByteArrayOutputStream();
        collect(root, 0, output, source);
        return ByteString.copyFrom(output.toByteArray());
    }

    private void collect(ByteString key, int depth, ByteArrayOutputStream out,
            Function<ByteString, ByteString> source) {
        var page = source.apply(key);
        if (page.size() < 2 || !key.equals(digest(page))) {
            throw new IllegalStateException("Shuffle evidence page absent or corrupt");
        }
        known.add(key);
        int size = page.size() - 1;
        if (page.byteAt(0) == 0 && size <= LEAF && out.size() <= MAX - size) {
            out.writeBytes(page.substring(1).toByteArray());
            return;
        }
        if (depth >= MAX_DEPTH || page.byteAt(0) != 1 || size % DIGEST != 0 || size > DIGEST * BRANCH) {
            throw new IllegalStateException("Invalid shuffle evidence branch");
        }
        for (int offset = 1; offset < page.size(); offset += DIGEST) {
            collect(page.substring(offset, offset + DIGEST), depth + 1, out, source);
        }
    }
}
