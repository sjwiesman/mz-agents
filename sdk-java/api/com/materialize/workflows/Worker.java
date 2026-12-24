package com.materialize.workflows;

import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.WebSocketTransport;
import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

/**
 * One connection to the runtime, which runs the code of an application when the runtime asks for it.
 *
 * {@snippet :
 * try (var worker = Worker.create(app, artifact, URI.create("ws://127.0.0.1:8888/connect"))) {
 *     worker.run();
 * }
 * }
 *
 * <p>A worker handles one job at a time, on a virtual thread of its own. Start several workers to handle
 * more. They can share one {@link Application}.
 *
 * <p>This version supports text, integers, booleans and records of these.
 */
public final class Worker implements AutoCloseable {
    private final Application app;
    private final byte[] artifact;
    private final URI endpoint;
    private volatile boolean closed;
    /** Set once, by {@link #run}. */
    private Thread thread;

    private Worker(Application app, byte[] artifact, URI endpoint) {
        this.app = app;
        this.artifact = artifact;
        this.endpoint = endpoint;
    }

    /**
     * Prepares a worker. It does not connect yet.
     *
     * @param app the code to run
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @return the worker
     * @throws UnsupportedOperationException if the application uses another type
     */
    public static Worker create(Application app, byte[] artifact, URI endpoint) {
        ApplicationDefinition definition = app.definition();
        for (Action<?, ?> action : definition.actions()) {
            Json.check(action + ": target", action.targetType());
            Json.check(action + ": receipt", action.receiptType());
        }
        definition.views().forEach(view -> Json.check(view.toString(), view.type()));
        for (Definition function : definition.functions()) {
            switch (function) {
                case Compute<?, ?> compute -> {
                    Json.check(compute + ": input", compute.inputType());
                    Json.check(compute + ": output", compute.outputType());
                }
                case Workflow<?, ?> workflow -> Json.check(workflow + ": output", workflow.outputType());
                case Decision<?, ?> decision -> Json.check(decision + ": output", decision.outputType());
                case View<?> _, Pool _, Action<?, ?> _ -> throw new AssertionError(function);
            }
        }
        return new Worker(app, artifact.clone(), Objects.requireNonNull(endpoint, "endpoint"));
    }

    /**
     * Connects and handles jobs. It returns when the runtime closes the connection normally or
     * {@link #close} is called. A worker runs once.
     *
     * @throws IOException if there is no connection or it is lost
     * @throws InterruptedException if the calling thread is interrupted. The worker is then closed
     * @throws IllegalStateException if a handler failed, the artifact is invalid or the worker has run
     *     already. The exception of a handler is the cause
     */
    public void run() throws IOException, InterruptedException {
        var session = new FutureTask<Void>(() -> {
            serve();
            return null;
        });
        synchronized (this) {
            if (thread != null) {
                throw new IllegalStateException("a worker runs once");
            }
            if (closed) {
                return;
            }
            thread = Thread.ofVirtual().name("mz-workflows-worker").start(session);
        }
        try {
            session.get();
        } catch (InterruptedException interrupted) {
            close();
            throw interrupted;
        } catch (ExecutionException failed) {
            switch (failed.getCause()) {
                case IOException lost -> throw lost;
                case RuntimeException problem -> throw problem;
                case Error problem -> throw problem;
                case Throwable other -> throw new IllegalStateException(other);
            }
        }
    }

    /**
     * Stops the worker and waits until it has released its connection. A running handler is interrupted and
     * unwinds at its next operation, so this waits for a handler that ignores the interrupt, even if the
     * timeout of its action has passed. Closing a worker again does nothing.
     */
    @Override
    public void close() {
        Thread running;
        synchronized (this) {
            closed = true;
            running = thread;
        }
        // A handler can close its own worker. Its next operation ends the session.
        if (running == null || running == Thread.currentThread() || running == Session.SERVED.get()) {
            return;
        }
        running.interrupt();
        boolean interrupted = false;
        while (true) {
            try {
                running.join();
                break;
            } catch (InterruptedException again) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void serve() throws IOException {
        try (var core = new NativeCore(artifact)) {
            // There is nothing to say to the runtime without a session.
            if (core.opened().hasClosed()) {
                throw Session.closed(core.opened().getClosed());
            }
            try (var transport = new WebSocketTransport(endpoint)) {
                new Session(app, core, transport, () -> closed).run();
            }
        } catch (InterruptedException interrupted) {
            // Only close() has this thread before a handler does.
        }
    }
}
