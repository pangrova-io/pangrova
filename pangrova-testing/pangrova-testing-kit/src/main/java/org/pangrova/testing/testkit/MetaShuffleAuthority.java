package org.pangrova.testing.testkit;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Owns a signed Rust deployment in the metastore interop JVM. No substitute in-memory lease registry. */
public final class MetaShuffleAuthority implements AutoCloseable {
    private static final String MAIN = "org.pangrova.metastore.client.LiveShuffleAuthority";
    private final Process process;
    private final Path trust;
    private final DataInputStream replies;
    private final DataOutputStream commands;
    private final Deployment deployment;

    public record Route(long epoch, long revision, long authorityEpoch) {
        private static Route read(DataInputStream in) throws IOException {
            return new Route(in.readLong(), in.readLong(), in.readLong());
        }
    }

    public record Deployment(int port, String cluster, String group, Route custody, Route execution, long enrollment) {
        public static Deployment read(DataInputStream in) throws IOException {
            return new Deployment(in.readInt(), in.readUTF(), in.readUTF(), Route.read(in), Route.read(in), in.readLong());
        }
    }

    public record Owner(String ownerId, String ownerIncarnation, long fencingToken) { }

    private MetaShuffleAuthority(Process process, Path trust, DataInputStream replies) throws IOException {
        this.process = process;
        this.trust = trust;
        this.replies = replies;
        commands = new DataOutputStream(process.getOutputStream());
        deployment = Deployment.read(replies);
    }

    public static MetaShuffleAuthority start(Path directory, Path serviceLeaf, Path testRoot)
            throws IOException, InterruptedException {
        Path work = Files.createTempDirectory(directory, "shuffle-meta-").toRealPath();
        Path trust = work.resolve("trust.pem");
        var log = work.resolve("authority.log");
        var child = MetaFixtureProcess.start(work, MAIN, serviceLeaf.toRealPath().toString(),
                testRoot.toRealPath().toString(), trust.toString());
        try {
            var input = new DataInputStream(child.getInputStream());
            awaitReply(child, input, Duration.ofMinutes(3));
            return new MetaShuffleAuthority(child, trust, input);
        } catch (IOException | InterruptedException failed) {
            child.destroyForcibly();
            if (failed instanceof InterruptedException interrupted) throw interrupted;
            throw new IOException("Shuffle MetaServer bootstrap failed. See " + log, failed);
        }
    }

    public Deployment deployment() {
        return deployment;
    }

    public Path trust() {
        return trust;
    }

    public Owner acquire(String query, Duration lease) {
        return request(1, query, lease.toMillis());
    }

    public Owner current(String query) {
        return request(2, query, 0);
    }

    public Owner yieldOwner(String query) {
        return request(4, query, 0);
    }

    public Owner successor(String query) {
        return request(5, query, 60_000);
    }

    /** Only an explicit false receipt proves that no remote cleanup is necessary. */
    public synchronized boolean seal(String query, long token) {
        var selected = request(8, query, token);
        try {
            boolean hasScope = replies.readBoolean();
            if (selected.fencingToken() != token) throw new IllegalStateException("Shuffle seal changed owner");
            return hasScope;
        } catch (IOException failure) {
            throw new IllegalStateException("Missing terminal Shuffle seal receipt for " + query, failure);
        }
    }

    public Owner retire(String query, long token) {
        return request(3, query, token);
    }

    public Owner admit(String query) {
        return request(6, query, 0);
    }

    public Owner reserve(String query, byte[] proof) {
        return request(7, query, 0, proof);
    }

    private Owner request(int action, String query, long argument) {
        return request(action, query, argument, null);
    }

    private synchronized Owner request(int action, String query, long argument, byte[] proof) {
        try {
            commands.writeByte(action);
            commands.writeUTF(query);
            if (action == 7) {
                commands.writeInt(proof.length);
                commands.write(proof);
            } else if (action != 2 && action != 6) {
                commands.writeLong(argument);
            }
            commands.flush();
            awaitReply(process, replies, Duration.ofSeconds(35));
            return new Owner(replies.readUTF(), replies.readUTF(), replies.readLong());
        } catch (IOException | InterruptedException failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new IllegalStateException("Cannot confirm selected MetaServer execution " + query, failure);
        }
    }

    private static void awaitReply(Process child, DataInputStream input, Duration timeout)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (input.available() == 0) {
            if (System.nanoTime() >= deadline) throw new IOException("MetaServer authority response timed out");
            if (child.waitFor(20, TimeUnit.MILLISECONDS)) {
                throw new IOException("MetaServer authority exited with " + child.exitValue());
            }
        }
    }

    @Override
    public void close() throws IOException, InterruptedException {
        try (replies) {
            commands.close();
            if (!process.waitFor(30, TimeUnit.SECONDS)) throw new IOException("MetaServer authority failed to stop");
            if (process.exitValue() != 0) throw new IOException("MetaServer authority failed " + process.exitValue());
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
