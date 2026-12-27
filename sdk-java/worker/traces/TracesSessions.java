package traces;

import com.materialize.workflows.Application;
import com.materialize.workflows.WorkerProcess;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Serves several connections from one JVM, for tests/conformance/embedded/bench.py.
 *
 * <p>Each session has its own {@link WorkerProcess}, and they share one {@link Application}. The path of a
 * connection is the number of its session. A session connects again after close code 1012, so the peer can
 * cancel a job and replay it. It ends when the peer closes normally.
 */
public final class TracesSessions {
    private TracesSessions() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: sdk-java/launch.sh example.traces/traces.TracesSessions"
                    + " <artifact-path> <websocket-address> <sessions>");
            System.exit(2);
        }
        byte[] artifact = Files.readAllBytes(Path.of(args[0]));
        Application app = Traces.application();
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var sessions = new ArrayList<Future<?>>();
            for (int i = 0; i < Integer.parseInt(args[2]); i++) {
                URI address = URI.create(args[1] + "/" + i);
                sessions.add(threads.submit(() -> {
                    serve(app, artifact, address);
                    return null;
                }));
            }
            for (var session : sessions) {
                session.get();
            }
        }
    }

    private static void serve(Application app, byte[] artifact, URI address) throws Exception {
        while (true) {
            try (var worker = WorkerProcess.create(app, artifact, address)) {
                worker.run();
                return;
            } catch (IOException lost) {
                // The SDK reports the close code only in the message.
                if (lost.getMessage() == null || !lost.getMessage().contains("closed with code 1012")) {
                    throw lost;
                }
            }
        }
    }
}
