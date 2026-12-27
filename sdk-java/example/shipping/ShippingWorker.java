package shipping;

import com.materialize.workflows.WorkerProcess;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Optional;

/**
 * Serves with a scripted carrier until the runtime closes the connection. An exception ends the process
 * with status 1.
 */
public final class ShippingWorker {
    /** Accepts every order. The log has one line with the request ID for each call, so a check can count them. */
    private record ScriptedCarrier(Path log) implements Carrier {
        @Override
        public String reserve(String requestId, String orderId, String zone, long boxes) throws IOException {
            Files.writeString(log, requestId + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return "truck-" + orderId;
        }

        @Override
        public Optional<String> find(String requestId, String orderId) throws IOException {
            if (Files.notExists(log)) {
                return Optional.empty();
            }
            try (var operations = Files.lines(log)) {
                return operations.anyMatch(requestId::equals) ? Optional.of("truck-" + orderId) : Optional.empty();
            }
        }
    }

    private ShippingWorker() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: sdk-java/ship.sh <artifact-path> <websocket-address> <log-path>");
            System.exit(2);
        }
        byte[] artifact = Files.readAllBytes(Path.of(args[0]));
        var app = ShippingApp.application(new ScriptedCarrier(Path.of(args[2])));
        try (var worker = WorkerProcess.create(app, artifact, URI.create(args[1]))) {
            worker.runUntilStopped();
        }
    }
}
