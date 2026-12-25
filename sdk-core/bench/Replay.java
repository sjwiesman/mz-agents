import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.host.Complete;
import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;
import com.materialize.workflows.internal.host.Run;
import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Runs the jobs of the benchmark through the FFM adapter of the Java SDK.
 *
 * <p>Usage: {@code Replay <fixture-directory> <warmup-jobs> <measured-jobs>}. README.md describes the
 * fixture and the report.
 */
public final class Replay {
    private final NativeCore core;
    private final ByteString invoke;
    private final String args;
    private final String result;

    /** The host messages of the last job, for their sizes. */
    private Input assigned;
    private Input completed;
    private Output ran;

    private Replay(NativeCore core, ByteString invoke, String args, String result) {
        this.core = core;
        this.invoke = invoke;
        this.args = args;
        this.result = result;
    }

    /** The callback. It checks its arguments and returns the prepared result. */
    private String echo(Run run) {
        check(run.getFn().equals("echo") && run.getArgs().equals(args), run);
        return result;
    }

    private Output job() {
        assigned = Input.newBuilder().setFrame(invoke).build();
        ran = core.step(assigned);
        check(ran.hasRun(), ran);
        Run run = ran.getRun();
        var complete = Complete.newBuilder().setToken(run.getToken()).setResult(echo(run));
        completed = Input.newBuilder().setComplete(complete).build();
        return core.step(completed);
    }

    /** The mean cost of an input that the core refuses at once. */
    private long crossing(int count) {
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            Output output = core.step(Input.getDefaultInstance());
            check(output.hasRejected(), output);
        }
        return (System.nanoTime() - start) / count;
    }

    // Assertions are off by default in the JVM.
    private static void check(boolean holds, Object actual) {
        if (!holds) {
            throw new AssertionError("unexpected " + actual);
        }
    }

    private static long collections() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionCount).sum();
    }

    private static long collectionMillis() {
        return ManagementFactory.getGarbageCollectorMXBeans().stream()
                .mapToLong(GarbageCollectorMXBean::getCollectionTime).sum();
    }

    public static void main(String[] arguments) throws IOException {
        long startup = ManagementFactory.getRuntimeMXBean().getUptime();
        Path fixture = Path.of(arguments[0]);
        int warmup = Integer.parseInt(arguments[1]);
        int jobs = Integer.parseInt(arguments[2]);
        byte[] artifact = Files.readAllBytes(fixture.resolve("artifact"));
        var expected = List.of(read(fixture, "batch"), read(fixture, "finish"));
        var system = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        var threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        var compiler = ManagementFactory.getCompilationMXBean();

        long start = System.nanoTime();
        try (var core = new NativeCore(artifact)) {
            long open = System.nanoTime() - start;
            check(core.opened().hasIdle(), core.opened());
            var host = new Replay(core, read(fixture, "invoke"),
                    Files.readString(fixture.resolve("args")), Files.readString(fixture.resolve("result")));

            long[] samples = new long[warmup + jobs];
            int bytesIn = 0;
            int bytesOut = 0;
            long cpu = 0;
            long allocated = 0;
            long collections = 0;
            long collecting = 0;
            long compiling = 0;
            for (int i = 0; i < samples.length; i++) {
                if (i == warmup) {
                    collections = collections();
                    collecting = collectionMillis();
                    compiling = compiler.getTotalCompilationTime();
                    allocated = threads.getCurrentThreadAllocatedBytes();
                    cpu = system.getProcessCpuTime();
                }
                long began = System.nanoTime();
                Output output = host.job();
                samples[i] = System.nanoTime() - began;
                check(output.hasIdle() && output.getFramesList().equals(expected), output);
                if (i == 0) {
                    bytesIn = host.assigned.getSerializedSize() + host.completed.getSerializedSize();
                    bytesOut = host.ran.getSerializedSize() + output.getSerializedSize();
                }
            }
            cpu = system.getProcessCpuTime() - cpu;
            allocated = (threads.getCurrentThreadAllocatedBytes() - allocated) / jobs;
            compiling = compiler.getTotalCompilationTime() - compiling;
            collecting = collectionMillis() - collecting;
            collections = collections() - collections;

            host.crossing(warmup);
            long crossing = host.crossing(warmup);
            System.out.printf(
                    "{\"open_ns\":%d,\"crossing_ns\":%d,\"bytes_in\":%d,\"bytes_out\":%d,\"cpu_ns\":%d,"
                            + "\"gc_count\":%d,\"gc_ms\":%d,\"jit_ms\":%d,\"allocated\":%d,\"startup_ms\":%d,"
                            + "\"samples\":[%s]}%n",
                    open, crossing, bytesIn, bytesOut, cpu, collections, collecting, compiling, allocated, startup,
                    Arrays.stream(samples).mapToObj(Long::toString).collect(Collectors.joining(",")));
        }
    }

    private static ByteString read(Path fixture, String name) throws IOException {
        return ByteString.copyFrom(Files.readAllBytes(fixture.resolve(name)));
    }
}
