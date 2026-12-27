package com.materialize.workflows;

import com.google.protobuf.ByteString;
import com.materialize.workflows.internal.Transport;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * One worker's side of the connection of a {@link WorkerProcess}, as the transport of its session.
 *
 * <p>The fields without a lock belong to the thread of the process. The worker tells that thread what it wants,
 * and the process answers through the synchronized methods. Neither ever waits for the other one there.
 */
final class Seat implements Transport {
    private final WorkerProcess process;

    /** Whether it was there from the start. If the first ones cannot work, no other one will. */
    final boolean initial;

    /** The number that the link gave it, or 0 before the hello. */
    int number;

    /** For each frame on its way, whether the worker knows nothing of it. */
    final Deque<Boolean> quiet = new ArrayDeque<>();

    /** The runtime has ended the worker, or nobody can hear it any more. */
    boolean over;

    /** Its code has ended. */
    boolean finished;

    /** It has a job. */
    boolean busy;

    /** It has to go once its job is done. */
    boolean leaving;

    /** The frame that asks for leave. It is set before the hello. */
    volatile ByteString farewell;

    volatile Thread thread;
    private volatile boolean cancelled;

    private final Deque<ByteString> frames = new ArrayDeque<>();
    private boolean greeted;
    private int unsent;
    private String end;
    private boolean normal;

    Seat(WorkerProcess process, boolean initial) {
        this.process = process;
        this.initial = initial;
    }

    // The worker calls these.

    /** Hands a frame over once the one before it has left. The first one is the hello. */
    @Override
    public synchronized void send(ByteString message) throws IOException, InterruptedException {
        if (!greeted) {
            greeted = true;
            process.tell(() -> process.open(this, message));
            return;
        }
        while (unsent > 0 && end == null) {
            wait();
        }
        if (end != null) {
            throw new IOException(end);
        }
        unsent++;
        process.tell(() -> process.send(this, message, false));
    }

    @Override
    public synchronized ByteString receive() throws IOException, InterruptedException {
        while (frames.isEmpty() && end == null) {
            wait();
        }
        if (!frames.isEmpty()) {
            return frames.remove();
        }
        if (normal) {
            return null;
        }
        throw new IOException(end);
    }

    @Override
    public void working(boolean job) {
        process.tell(() -> process.job(this, job));
    }

    /** The process does this when the code of the worker has ended. */
    @Override
    public void close() {}

    boolean cancelled() {
        return cancelled;
    }

    // The process calls these.

    synchronized void deliver(ByteString frame) {
        frames.add(frame);
        notifyAll();
    }

    synchronized void sent() {
        unsent--;
        notifyAll();
    }

    /** Nothing goes in or out any more. A normal end is the one that the worker asked for. */
    synchronized void end(String reason, boolean normal) {
        if (end == null) {
            end = reason;
            this.normal = normal;
            notifyAll();
        }
    }

    synchronized boolean ended() {
        return end != null;
    }

    void cancel() {
        cancelled = true;
        thread.interrupt();
    }
}
