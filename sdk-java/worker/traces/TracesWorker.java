package traces;

import com.materialize.workflows.WorkerProcess;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;

/** Serves until the runtime closes the connection. An exception ends the process with status 1. */
public final class TracesWorker {
    private TracesWorker() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("usage: sdk-java/run.sh <artifact-path> <websocket-address>");
            System.exit(2);
        }
        byte[] artifact = Files.readAllBytes(Path.of(args[0]));
        try (var worker = WorkerProcess.create(Traces.application(), artifact, URI.create(args[1]))) {
            worker.run();
        }
    }
}
