package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.LeavingTransport;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.Transport;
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
 * <p>The call budget limits how many nested calls without a stored answer one job runs before it hands the
 * rest back to the runtime. It is 128 unless you set it. With 0 every such call becomes a job of its own.
 *
 * <p>Values keep their precision. A {@code double} is finite, a {@code BigDecimal} has no negative scale, and
 * an {@code Instant} has whole microseconds in the years 1 to 9999. A worker rejects any other value and
 * never rounds it.
 */
public final class Worker implements AutoCloseable {
    static final int DEFAULT_CALL_BUDGET = 128;
    static final int MAX_CALL_BUDGET = 1024;

    /** Connects to the runtime. A worker does this once, after the start hooks. */
    @FunctionalInterface
    private interface Connector {
        Transport connect() throws IOException, InterruptedException;
    }

    /** Copies messages between the public interface and the one of the session. */
    private record Adapter(Connection connection) implements Transport {
        @Override
        public void send(ByteString message) throws IOException, InterruptedException {
            connection.send(message.toByteArray());
        }

        @Override
        public ByteString receive() throws IOException, InterruptedException {
            byte[] message = connection.receive();
            return message == null ? null : ByteString.copyFrom(message);
        }

        @Override
        public void close() {
            connection.close();
        }
    }

    private final Application app;
    private final byte[] artifact;
    private final Connector connector;
    private final int callBudget;
    /** Null stands for a digest of the handlers. */
    private String code;
    private volatile boolean closed;
    /** Set once, by {@link #run}. */
    private Thread thread;
    /** Set by {@link #stop}. */
    private boolean stopping;
    /** Null until the worker has connected. */
    private LeavingTransport open;

    private Worker(Application app, byte[] artifact, Connector connector, int callBudget) {
        this.app = Objects.requireNonNull(app, "app");
        this.artifact = artifact.clone();
        this.connector = connector;
        this.callBudget = checked(callBudget);
    }

    /**
     * Prepares a worker with the default call budget. It does not connect yet.
     *
     * @param app the code to run
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @return the worker
     */
    public static Worker create(Application app, byte[] artifact, URI endpoint) {
        return create(app, artifact, endpoint, DEFAULT_CALL_BUDGET);
    }

    /**
     * Prepares a worker. It does not connect yet.
     *
     * @param app the code to run
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @param callBudget the nested calls that one job can run, from 0 to 1024
     * @return the worker
     * @throws IllegalArgumentException if the call budget is out of range
     */
    public static Worker create(Application app, byte[] artifact, URI endpoint, int callBudget) {
        Objects.requireNonNull(endpoint, "endpoint");
        return new Worker(app, artifact, () -> new WebSocketTransport(endpoint), callBudget);
    }

    /**
     * Prepares a worker with the default call budget on a connection that the caller supplies.
     *
     * @param app the code to run
     * @param artifact the encoded application that the peer expects
     * @param connection carries the messages. The worker closes it at the end of the session
     * @return the worker
     */
    public static Worker over(Application app, byte[] artifact, Connection connection) {
        return over(app, artifact, connection, DEFAULT_CALL_BUDGET);
    }

    /**
     * Prepares a worker on a connection that the caller supplies. A test can pass a script, and so run the
     * code of an application without a runtime.
     *
     * @param app the code to run
     * @param artifact the encoded application that the peer expects
     * @param connection carries the messages. The worker closes it at the end of the session. If it fails
     *     before the session starts, the connection stays open
     * @param callBudget the nested calls that one job can run, from 0 to 1024
     * @return the worker
     * @throws IllegalArgumentException if the call budget is out of range
     */
    public static Worker over(Application app, byte[] artifact, Connection connection, int callBudget) {
        var adapter = new Adapter(Objects.requireNonNull(connection, "connection"));
        return new Worker(app, artifact, () -> adapter, callBudget);
    }

    /**
     * Names the code of this worker, such as the hash of its image or commit. The runtime refuses a worker that
     * has the build of another one and names other code, because equal builds have to give equal answers.
     *
     * <p>Without this the worker hashes the classes that define its handlers. That misses a change in a class
     * that a handler calls.
     *
     * @param code equal for equal code, or empty to skip the check
     * @return this worker
     */
    public Worker identifiedBy(String code) {
        this.code = Objects.requireNonNull(code, "code");
        return this;
    }

    static int checked(int callBudget) {
        if (callBudget < 0 || callBudget > MAX_CALL_BUDGET) {
            throw new IllegalArgumentException(
                    "the call budget is from 0 to " + MAX_CALL_BUDGET + ", not " + callBudget);
        }
        return callBudget;
    }

    /**
     * Runs the start hooks of the application, connects and handles jobs. It returns when the runtime
     * closes the connection normally, which it does after {@link #stop}, or when {@link #close} is called. A
     * worker runs once.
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
            if (closed || stopping) {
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
     * Like {@link #run}, as the whole work of this process. The first SIGTERM or Ctrl+C calls {@link #stop}. The
     * second one ends the process as usual.
     *
     * @throws IOException if there is no connection or it is lost
     * @throws InterruptedException if the calling thread is interrupted. The worker is then closed
     */
    public void runUntilStopped() throws IOException, InterruptedException {
        StopSignals.onFirst(() -> {
            System.err.println("Stopping after the current job. Repeat to stop at once.");
            stop();
        });
        run();
    }

    /**
     * Asks the runtime for no more jobs. The worker finishes the job that it has, and then {@link #run} returns.
     * This does not wait for that. Use it to remove a worker without losing work. After {@link #close} the
     * runtime runs an open job again on another worker, and nobody knows whether an action has happened.
     */
    public void stop() {
        LeavingTransport transport;
        synchronized (this) {
            stopping = true;
            transport = open;
        }
        if (transport == null) {
            return;
        }
        try {
            transport.leave();
        } catch (IOException lost) {
            // The worker finds out by itself, and run() reports it.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stops the worker at once and waits until it has released its connection. A running handler is interrupted and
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

    /** Opens the core first, so an invalid artifact starts no client. */
    private void serve() throws Exception {
        try (var core = new NativeCore(artifact)) {
            // There is nothing to say to the runtime without a session.
            if (core.opened().hasClosed()) {
                throw Session.closed(core.opened().getClosed());
            }
            core.introduce(code != null ? code : CodeDigest.of(app.callbacks()));
            app.callbacks().start();
            try (var transport = new LeavingTransport(connector.connect(), core.farewell())) {
                boolean late;
                synchronized (this) {
                    open = transport;
                    late = stopping;
                }
                if (late) {
                    transport.leave();
                }
                new Session(app, core, transport, () -> closed, callBudget).run();
            }
        } catch (InterruptedException interrupted) {
            // A start hook can also be interrupted by something other than close().
            if (!closed) {
                throw interrupted;
            }
        }
    }
}
