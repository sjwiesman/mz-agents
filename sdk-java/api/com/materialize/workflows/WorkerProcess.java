package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.NativeCore;
import com.materialize.workflows.internal.ProcessSocket;
import com.materialize.workflows.internal.host.Carried;
import com.materialize.workflows.internal.host.LinkInput;
import com.materialize.workflows.internal.host.LinkOutput;
import com.materialize.workflows.internal.host.Next;
import com.materialize.workflows.internal.host.Over;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * The workers of this process, which run the code of an application when the runtime asks for it.
 *
 * {@snippet :
 * try (var process = WorkerProcess.create(app, artifact, URI.create("ws://127.0.0.1:8888/connect"), 8)) {
 *     process.runUntilStopped();
 * }
 * }
 *
 * <p>Each worker handles one job at a time, on a thread of its own. All of them share one {@link Application} and
 * one connection. A handler that blocks holds up only its own worker. A crash of the process ends the jobs
 * of all of them, so start several processes to limit that.
 *
 * <p>A worker that fails is replaced after a second. If workers keep failing and no job ends, the others finish
 * their jobs and {@link #run} throws.
 *
 * <p>The call budget limits how many nested calls without a stored answer one job runs before it hands the
 * rest back to the runtime. It is 128 unless you set it. With 0 every such call becomes a job of its own.
 *
 * <p>Values keep their precision. A {@code double} is finite, a {@code BigDecimal} has no negative scale, and
 * an {@code Instant} has whole microseconds in the years 1 to 9999. A worker rejects any other value and
 * never rounds it.
 */
public final class WorkerProcess implements AutoCloseable {
    /** The runtime accepts no more from one process. */
    static final int MAX_WORKERS = 1024;

    private static final System.Logger LOG = System.getLogger(WorkerProcess.class.getName());

    /** How long the place of a worker stays empty after a failure, or if the runtime had no room for it. */
    private static final Duration PAUSE = Duration.ofSeconds(1);

    private static final Duration FULL = Duration.ofSeconds(10);

    /** How long jobs may go on when nobody can hear their answers any more, and then after the interrupt. */
    private static final Duration GRACE = Duration.ofSeconds(10);

    private static final Duration CLEANUP = Duration.ofSeconds(1);

    private final Application app;
    private final byte[] artifact;
    private final URI endpoint;
    private final int workers;
    private final int callBudget;
    /** Null stands for a digest of the handlers. */
    private String code;

    /** What the workers, the socket and the timers want from the thread of this process, in their order. */
    private final BlockingQueue<Runnable> events = new LinkedBlockingQueue<>();
    /** The threads of the workers. */
    private final Set<Thread> threads = ConcurrentHashMap.newKeySet();

    private volatile boolean closed;
    /** Set once, by {@link #run}. */
    private Thread thread;
    /** Set by {@link #stop}. */
    private boolean stopping;

    // The rest belongs to the thread of this process.

    private String identity;
    private NativeCore.Link link;
    private ProcessSocket socket;
    /** Whether the socket still has a message that it has not sent. */
    private boolean sending;

    private final Set<Seat> seats = new HashSet<>();
    private final Map<Integer, Seat> numbered = new HashMap<>();
    /** How many workers failed since a job ended well, and why the last one did. */
    private int failures;

    private Throwable last;
    private boolean draining;
    private boolean done;
    /** What {@link #run} throws. */
    private Throwable error;

    private IOException lost;
    private boolean lostNormally;

    private WorkerProcess(Application app, byte[] artifact, URI endpoint, int workers, int callBudget) {
        this.app = Objects.requireNonNull(app, "app");
        this.artifact = artifact.clone();
        this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
        this.workers = countOf(workers);
        this.callBudget = Worker.checked(callBudget);
    }

    /**
     * Prepares a process with one worker and the default call budget. It does not connect yet.
     *
     * @param app the code to run
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @return the process
     */
    public static WorkerProcess create(Application app, byte[] artifact, URI endpoint) {
        return create(app, artifact, endpoint, 1);
    }

    /**
     * Prepares a process with the default call budget. It does not connect yet.
     *
     * @param app the code to run. Its handlers run on several threads at once if there are several workers
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @param workers the jobs that this process runs at a time, from 1 to 1024
     * @return the process
     * @throws IllegalArgumentException if the number of workers is out of range
     */
    public static WorkerProcess create(Application app, byte[] artifact, URI endpoint, int workers) {
        return create(app, artifact, endpoint, workers, Worker.DEFAULT_CALL_BUDGET);
    }

    /**
     * Prepares a process. It does not connect yet.
     *
     * @param app the code to run. Its handlers run on several threads at once if there are several workers
     * @param artifact the encoded application that is installed in the runtime
     * @param endpoint the address of the runtime, which starts with {@code ws://} or {@code wss://}
     * @param workers the jobs that this process runs at a time, from 1 to 1024
     * @param callBudget the nested calls that one job can run, from 0 to 1024
     * @return the process
     * @throws IllegalArgumentException if a number is out of range
     */
    public static WorkerProcess create(
            Application app, byte[] artifact, URI endpoint, int workers, int callBudget) {
        return new WorkerProcess(app, artifact, endpoint, workers, callBudget);
    }

    static int countOf(int workers) {
        if (workers < 1 || workers > MAX_WORKERS) {
            throw new IllegalArgumentException("a process has from 1 to " + MAX_WORKERS + " workers, not " + workers);
        }
        return workers;
    }

    /**
     * Names the code of this process, such as the hash of its image or commit. The runtime refuses a worker that
     * has the build of another one and names other code, because equal builds have to give equal answers.
     *
     * <p>Without this the process hashes the classes that define its handlers. That misses a change in a class
     * that a handler calls.
     *
     * @param code equal for equal code, or empty to skip the check
     * @return this process
     */
    public WorkerProcess identifiedBy(String code) {
        this.code = Objects.requireNonNull(code, "code");
        return this;
    }

    /**
     * Runs the start hooks of the application, connects and handles jobs. It returns after {@link #stop} once
     * every worker has finished its job, when an idle runtime closes the connection normally, or when
     * {@link #close} is called. A process runs once.
     *
     * @throws IOException if there is no connection, it is lost, or the runtime refuses the build or its code
     * @throws InterruptedException if the calling thread is interrupted. The process is then closed
     * @throws IllegalStateException if a start hook failed, the artifact is invalid, the workers keep failing or
     *     the process has run already
     */
    public void run() throws IOException, InterruptedException {
        var service = new FutureTask<Void>(() -> {
            serve();
            return null;
        });
        synchronized (this) {
            if (thread != null) {
                throw new IllegalStateException("a worker process runs once");
            }
            if (closed || stopping) {
                return;
            }
            thread = Thread.ofPlatform().daemon().name("mz-workflows-process").start(service);
        }
        try {
            service.get();
        } catch (InterruptedException interrupted) {
            close();
            throw interrupted;
        } catch (ExecutionException failed) {
            switch (failed.getCause()) {
                case IOException problem -> throw problem;
                case RuntimeException problem -> throw problem;
                case Error problem -> throw problem;
                case Throwable other -> throw new IllegalStateException(other);
            }
        }
    }

    /**
     * Like {@link #run}, as the whole work of this program. The first SIGTERM or Ctrl+C calls {@link #stop}. The
     * second one ends the program as usual.
     *
     * @throws IOException if there is no connection, it is lost, or the runtime refuses the build or its code
     * @throws InterruptedException if the calling thread is interrupted. The process is then closed
     */
    public void runUntilStopped() throws IOException, InterruptedException {
        StopSignals.onFirst(() -> {
            System.err.println("Stopping after the current jobs. Repeat to stop at once.");
            stop();
        });
        run();
    }

    /**
     * Asks the runtime for no more jobs. The workers finish the jobs that they have, and then {@link #run} returns.
     * This does not wait for that. Use it to remove a process without losing work. After {@link #close} the
     * runtime runs the open jobs again on other workers, and nobody knows whether an action has happened.
     */
    public void stop() {
        synchronized (this) {
            stopping = true;
        }
        tell(this::drain);
    }

    /**
     * Stops all workers at once and waits until the connection is closed. Running handlers are interrupted and
     * unwind at their next operation. This waits a second for them. One that ignores the interrupt goes on
     * without a worker. Closing a process again does nothing.
     */
    @Override
    public void close() {
        Thread running;
        synchronized (this) {
            closed = true;
            running = thread;
        }
        if (running == null) {
            return;
        }
        running.interrupt();
        // A handler can close its own process. Its next operation ends its session.
        Thread served = Session.SERVED.get();
        Thread current = Thread.currentThread();
        if (running == current || threads.contains(current) || (served != null && threads.contains(served))) {
            return;
        }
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
            current.interrupt();
        }
    }

    // The thread of this process

    void tell(Runnable event) {
        events.add(event);
    }

    private void serve() throws Exception {
        boolean interrupted = false;
        try {
            // An invalid artifact starts no client.
            try (var core = new NativeCore(artifact)) {
                if (core.opened().hasClosed()) {
                    throw Session.closed(core.opened().getClosed());
                }
            }
            // A replacement has to have the same code, even if the files have changed by then.
            identity = code != null ? code : CodeDigest.of(app.callbacks());
            app.callbacks().start();
            try (var opened = new NativeCore.Link();
                    var connected = new ProcessSocket(endpoint, new Socket())) {
                link = opened;
                socket = connected;
                for (int i = 0; i < workers; i++) {
                    hire(true);
                }
                try {
                    while (!done && lost == null) {
                        events.take().run();
                        write();
                    }
                } finally {
                    interrupted = seats.stream().anyMatch(seat -> seat.busy && !seat.over && !seat.finished);
                    dismiss();
                }
            }
        } catch (InterruptedException closing) {
            // A start hook can also be interrupted by something other than close().
            if (!closed) {
                throw closing;
            }
        }
        if (closed) {
            return;
        }
        switch (error) {
            case null -> {}
            case Error problem -> throw problem;
            case Exception problem -> throw problem;
            case Throwable other -> throw new IllegalStateException(other);
        }
        // A runtime that stops closes an idle connection normally, and then nothing has gone wrong.
        if (lost != null && (interrupted || !lostNormally)) {
            throw lost;
        }
    }

    /** Hands what the socket reports to the thread of this process. */
    private final class Socket implements ProcessSocket.Events {
        @Override
        public void received(ByteString message) {
            tell(() -> receive(message));
        }

        @Override
        public void sent() {
            tell(() -> sending = false);
        }

        @Override
        public void closed(IOException why, boolean normally) {
            tell(() -> lose(why, normally));
        }
    }

    private void lose(IOException why, boolean normally) {
        if (lost == null) {
            lost = why;
            lostNormally = normally;
        }
    }

    private LinkOutput step(LinkInput.Builder input) {
        LinkOutput output = link.step(input.build());
        if (output.hasBroken()) {
            lose(new IOException("the connection is broken: " + output.getBroken()), false);
        }
        return output;
    }

    private void receive(ByteString message) {
        LinkOutput output = step(LinkInput.newBuilder().setReceived(message));
        switch (output.getOutputCase()) {
            case FRAME -> numbered.get(output.getFrame().getWorker()).deliver(output.getFrame().getFrame());
            case FAILED -> numbered.get(output.getFailed()).end("the runtime sent too long a frame", false);
            case OVER -> over(numbered.remove(output.getOver().getWorker()), output.getOver());
            default -> {}
        }
    }

    /** Gives the socket its next message, if it can take one and a worker has one. */
    private void write() {
        if (sending || done || lost != null) {
            return;
        }
        LinkOutput output = step(LinkInput.newBuilder().setNext(Next.getDefaultInstance()));
        if (!output.hasMessage()) {
            return;
        }
        sending = true;
        Seat seat = numbered.get(output.getMessage().getSent());
        // The worker can hand over its next frame while this one leaves.
        if (seat != null && !seat.quiet.remove()) {
            seat.sent();
        }
        socket.send(output.getMessage().getData());
    }

    void open(Seat seat, ByteString hello) {
        if (done || lost != null) {
            seat.end("the process is stopping", false);
            return;
        }
        LinkOutput output = step(LinkInput.newBuilder().setOpen(hello));
        if (output.hasBroken()) {
            return;
        }
        seat.number = output.getOpened();
        numbered.put(seat.number, seat);
        if (seat.leaving) {
            send(seat, seat.farewell, true);
        }
    }

    /** Queues a frame. A quiet one is not from the worker. */
    void send(Seat seat, ByteString frame, boolean quiet) {
        if (seat.over || seat.finished || done || lost != null) {
            return;
        }
        var carried = Carried.newBuilder().setWorker(seat.number).setFrame(frame);
        if (step(LinkInput.newBuilder().setSend(carried)).hasFailed()) {
            seat.end("a frame is too long", false);
            return;
        }
        seat.quiet.add(quiet);
    }

    void job(Seat seat, boolean busy) {
        seat.busy = busy;
        if (!busy) {
            failures = 0;
        }
    }

    /** The code of a worker has ended, with an error unless the process knows the reason already. */
    private void finished(Seat seat, Throwable problem) {
        seat.finished = true;
        if (seat.over) {
            seats.remove(seat);
        } else if (seat.number != 0) {
            if (problem != null && !done) {
                last = problem;
                LOG.log(System.Logger.Level.WARNING, "a worker failed", problem);
            }
            if (lost == null) {
                // What it said before goes out first. The runtime answers, and that frees its place.
                step(LinkInput.newBuilder().setEnd(seat.number));
            }
        } else {
            seat.over = true;
            seats.remove(seat);
            if (seat.initial) {
                error = error == null ? problem : error;
                done = true;
            } else {
                last = problem;
                LOG.log(System.Logger.Level.WARNING, "a worker did not start", problem);
                replace();
                settle();
            }
        }
    }

    // Who works here

    private void hire(boolean initial) {
        var seat = new Seat(this, initial);
        seats.add(seat);
        // A worker that hangs must not keep the program alive. Virtual threads would share a few cores, and a
        // handler that computes would hold up the others.
        seat.thread = Thread.ofPlatform().daemon().name("mz-workflows-worker").unstarted(() -> live(seat));
        threads.add(seat.thread);
        seat.thread.start();
    }

    /** The life of a worker, on its thread. */
    private void live(Seat seat) {
        Throwable problem = null;
        try (var core = new NativeCore(artifact)) {
            core.introduce(identity);
            seat.farewell = core.farewell();
            new Session(app, core, seat, seat::cancelled, callBudget).run();
        } catch (Throwable failed) { // The process decides what this means.
            problem = failed instanceof IOException && seat.ended() ? null : failed;
        } finally {
            threads.remove(Thread.currentThread());
        }
        Throwable why = problem;
        tell(() -> finished(seat, why));
    }

    private void over(Seat seat, Over over) {
        seat.over = true;
        if (seat.finished) {
            seats.remove(seat);
        }
        seat.end("the runtime ended the worker: " + over.getReason(), over.getCause() == Over.Cause.CAUSE_LEFT);
        switch (over.getCause()) {
            case CAUSE_LEFT -> {}
            case CAUSE_REFUSED -> fail(new IOException("the runtime refused the worker: " + over.getReason()));
            case CAUSE_FULL -> {
                LOG.log(
                        System.Logger.Level.WARNING,
                        "the runtime has no room for another worker: " + over.getReason() + ". Trying again later");
                later(FULL);
            }
            default -> {
                if (!over.getReason().isEmpty()) {
                    LOG.log(System.Logger.Level.WARNING, "the runtime ended a worker: " + over.getReason());
                }
                replace();
            }
        }
        settle();
    }

    private void replace() {
        failures++;
        // One slow service can hit all of them at once.
        if (failures > 2 * workers) {
            fail(new IllegalStateException(failures + " workers failed one after the other", last));
        } else {
            later(PAUSE);
        }
    }

    private void later(Duration pause) {
        CompletableFuture.delayedExecutor(pause.toMillis(), TimeUnit.MILLISECONDS)
                .execute(() -> tell(() -> {
                    if (draining || done || lost != null) {
                        return;
                    }
                    long hung = hung().size();
                    if (hung >= workers) {
                        fail(new IllegalStateException(hung + " workers do not stop"));
                    } else {
                        hire(false);
                    }
                }));
    }

    /** The workers that are over and whose code goes on all the same. */
    private Set<Seat> hung() {
        var hung = new HashSet<>(seats);
        hung.removeIf(seat -> !seat.over || seat.finished);
        return hung;
    }

    private void fail(Exception problem) {
        error = error == null ? problem : error;
        drain();
    }

    /** Lets every worker finish its job, and hires nobody. The connection ends with the last one. */
    private void drain() {
        if (draining) {
            return;
        }
        draining = true;
        for (Seat seat : seats) {
            seat.leaving = true;
            // One that has not opened yet asks as soon as it does.
            if (seat.number != 0) {
                send(seat, seat.farewell, true);
            }
        }
        settle();
    }

    private void settle() {
        if (draining && seats.stream().allMatch(seat -> seat.over)) {
            done = true;
        }
    }

    /**
     * Nobody can hear the workers any more. A handler that is under way may finish what it does. After that, or at
     * once if somebody closes this process, it is interrupted. This gives up on one that ignores that.
     */
    private void dismiss() {
        done = true;
        // One whose code has ended only waited for the runtime to say so.
        seats.removeIf(seat -> seat.finished);
        Set<Seat> hung = hung();
        String why = lost == null ? "the process is stopping" : lost.getMessage();
        for (Seat seat : seats) {
            seat.over = true;
            seat.end(why == null ? "the connection failed" : why, false);
        }
        try {
            if (!closed) {
                await(GRACE, () -> hung.containsAll(seats));
            }
        } catch (InterruptedException closing) {
            // The next lines do what it asks for.
        }
        seats.forEach(Seat::cancel);
        try {
            await(CLEANUP, seats::isEmpty);
        } catch (InterruptedException closing) {
            // Nothing is left to hurry.
        }
    }

    private void await(Duration limit, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + limit.toNanos();
        while (!condition.getAsBoolean()) {
            Runnable event = events.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (event == null) {
                return;
            }
            event.run();
        }
    }
}
