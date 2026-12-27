package com.materialize.workflows;

import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;

/**
 * The commands of an application, for its own {@code main}.
 *
 * {@snippet :
 * public static void main(String[] args) throws Exception {
 *     CommandLine.run(DEFINITION, () -> application(Payments.connect(System.getenv("PAYMENTS_KEY"))), args);
 * }
 * }
 *
 * <ul>
 *   <li>{@code build --out <path>} writes the artifact to install and prints its fingerprint. It needs no
 *       bound code, so it runs where there are no credentials.
 *   <li>{@code serve [--connect <address>] [--workers <count>] [--call-budget <calls>] [--code <id>]} runs a
 *       {@link WorkerProcess} until somebody stops it. The address is {@code ws://127.0.0.1:8888/connect} by
 *       default, with one worker. {@link WorkerProcess#identifiedBy} explains the code.
 * </ul>
 */
public final class CommandLine {
    private static final String ENDPOINT = "ws://127.0.0.1:8888/connect";
    private static final String USAGE = """
            usage: build --out <path>
                   serve [--connect <address>] [--workers <count>] [--call-budget <calls>] [--code <id>]""";

    /** A mistake in the arguments or the declarations. Its message is all that the user needs. */
    static final class UsageException extends Exception {
        private static final long serialVersionUID = 1L;

        UsageException(String message) {
            super(message);
        }
    }

    private CommandLine() {}

    /**
     * Runs the command in the arguments. If they are wrong or the core refuses the declarations, this
     * prints the reason and ends the process with status 2.
     *
     * @param definition what the application declares
     * @param application binds the code. Only {@code serve} calls it, so create clients in it
     * @param args the arguments of {@code main}
     * @throws Exception if the code cannot be bound, a file cannot be written or the worker fails
     */
    public static void run(ApplicationDefinition definition, Callable<Application> application, String... args)
            throws Exception {
        try {
            execute(definition, application, System.out, args);
        } catch (UsageException mistake) {
            System.err.println(mistake.getMessage());
            System.exit(2);
        }
    }

    /** Like {@link #run}, but leaves the process alone. */
    static void execute(
            ApplicationDefinition definition, Callable<Application> application, PrintStream out, String... args)
            throws Exception {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(application, "application");
        switch (args.length == 0 ? "" : args[0]) {
            case "build" -> {
                String path = options(args, Set.of("--out")).get("--out");
                if (path == null) {
                    throw new UsageException("build needs --out\n" + USAGE);
                }
                build(definition, Path.of(path), out);
            }
            case "serve" -> {
                var options = options(args, Set.of("--connect", "--workers", "--call-budget", "--code"));
                URI endpoint = endpoint(options.getOrDefault("--connect", ENDPOINT));
                int workers = workers(options.get("--workers"));
                int budget = budget(options.get("--call-budget"));
                serve(definition, application, endpoint, workers, budget, options.get("--code"));
            }
            default -> throw new UsageException(USAGE);
        }
    }

    private static void build(ApplicationDefinition definition, Path path, PrintStream out)
            throws IOException, UsageException {
        byte[] artifact = artifact(definition);
        Files.write(path, artifact);
        out.println(definition.fingerprint());
    }

    private static void serve(
            ApplicationDefinition definition,
            Callable<Application> application,
            URI endpoint,
            int workers,
            int budget,
            String code)
            throws Exception {
        byte[] artifact = artifact(definition);
        Application app = application.call();
        if (app.definition() != definition) {
            throw new IllegalArgumentException(
                    definition + ": the code is bound to another definition, " + app.definition());
        }
        try (var process = WorkerProcess.create(app, artifact, endpoint, workers, budget)) {
            if (code != null) {
                process.identifiedBy(code);
            }
            process.runUntilStopped();
        }
    }

    private static byte[] artifact(ApplicationDefinition definition) throws UsageException {
        try {
            return definition.buildArtifact();
        } catch (IllegalArgumentException refused) {
            throw new UsageException(definition + ": " + refused.getMessage());
        }
    }

    private static Map<String, String> options(String[] args, Set<String> known) throws UsageException {
        var options = new HashMap<String, String>();
        for (int i = 1; i < args.length; i += 2) {
            if (!known.contains(args[i])) {
                throw new UsageException(args[0] + " has no option " + args[i] + "\n" + USAGE);
            }
            if (i + 1 == args.length) {
                throw new UsageException(args[i] + " needs a value\n" + USAGE);
            }
            if (options.put(args[i], args[i + 1]) != null) {
                throw new UsageException(args[i] + " is given twice\n" + USAGE);
            }
        }
        return options;
    }

    private static URI endpoint(String text) throws UsageException {
        try {
            URI address = URI.create(text);
            if (("ws".equals(address.getScheme()) || "wss".equals(address.getScheme())) && address.getHost() != null) {
                return address;
            }
        } catch (IllegalArgumentException malformed) {
            // The message below covers this too.
        }
        throw new UsageException("--connect takes an address that starts with ws:// or wss://, not " + text);
    }

    private static int workers(String text) throws UsageException {
        if (text == null) {
            return 1;
        }
        try {
            return WorkerProcess.countOf(Integer.parseInt(text));
        } catch (IllegalArgumentException invalid) {
            throw new UsageException(
                    "--workers takes a number from 1 to " + WorkerProcess.MAX_WORKERS + ", not " + text);
        }
    }

    private static int budget(String text) throws UsageException {
        if (text == null) {
            return Worker.DEFAULT_CALL_BUDGET;
        }
        try {
            return Worker.checked(Integer.parseInt(text));
        } catch (IllegalArgumentException invalid) {
            throw new UsageException(
                    "--call-budget takes a number from 0 to " + Worker.MAX_CALL_BUDGET + ", not " + text);
        }
    }
}
