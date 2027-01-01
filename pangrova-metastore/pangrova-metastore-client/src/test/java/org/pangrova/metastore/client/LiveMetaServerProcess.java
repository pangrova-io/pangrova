package org.pangrova.metastore.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** One real compiled meta-server OS process with bounded log observation and graceful shutdown. */
final class LiveMetaServerProcess implements AutoCloseable {
    private static final Pattern APPLIED_INDEX = Pattern.compile("\"applied_index\":(\\d+)");

    private final Process process;
    private final List<String> lines = new ArrayList<>();
    private final Thread drainer;
    private boolean drained;

    private LiveMetaServerProcess(Process process) {
        this.process = process;
        this.drainer = new Thread(this::drain, "live-meta-server-log");
        this.drainer.setDaemon(true);
        this.drainer.start();
    }

    static LiveMetaServerProcess start(Path binary, List<String> arguments) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(binary.toString());
        command.addAll(arguments);
        return new LiveMetaServerProcess(new ProcessBuilder(command).redirectErrorStream(true).start());
    }

    Process process() { return process; }

    long awaitListenerReady(Duration timeout) throws Exception {
        String line = awaitLine("\"event\":\"listener_ready\"", timeout);
        Matcher matcher = APPLIED_INDEX.matcher(line);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : 0L;
    }

    String awaitRelease(Duration timeout) throws Exception {
        return awaitLine("root recovery release committed at", timeout);
    }

    String awaitLine(String needle, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (lines) {
            while (true) {
                for (String line : lines) {
                    if (line.contains(needle)) return line;
                }
                if (drained && !process.isAlive()) {
                    throw new IllegalStateException("meta-server ended before '" + needle + "':\n" + output());
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new IllegalStateException("Timed out waiting for '" + needle + "' in live meta-server:\n"
                            + output());
                }
                lines.wait(Math.max(1L, Math.min(TimeUnit.NANOSECONDS.toMillis(remaining), 100L)));
            }
        }
    }

    boolean isAlive() { return process.isAlive(); }

    int exitValue() { return process.exitValue(); }

    String output() {
        synchronized (lines) {
            return String.join("\n", lines);
        }
    }

    void stopGracefully() throws Exception {
        if (!process.isAlive()) return;
        // Process.destroy() closes the Java pipe while the server is still draining.
        // Signal the process without losing its final shutdown status and diagnostics.
        if (!process.toHandle().destroy() && process.isAlive()) {
            throw new AssertionError("Could not deliver SIGTERM to meta-server");
        }
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("meta-server did not exit cleanly on SIGTERM:\n" + output());
        }
        if (process.exitValue() != 0) {
            throw new AssertionError("meta-server exited non-zero on SIGTERM: " + process.exitValue()
                    + "\n" + output());
        }
        drainer.join(5000);
    }

    private void drain() {
        try (var reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                synchronized (lines) {
                    lines.add(line);
                    lines.notifyAll();
                }
            }
        } catch (IOException failure) {
            synchronized (lines) {
                lines.add("meta-server log read failed: " + failure);
                lines.notifyAll();
            }
        } finally {
            synchronized (lines) {
                drained = true;
                lines.notifyAll();
            }
        }
    }

    @Override
    public void close() throws Exception {
        stopGracefully();
    }
}
