package com.materialize.workflows.internal;

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Lets another thread say that the worker wants no more jobs, while the session goes on.
 *
 * <p>The farewell can go out between any two frames of a job. It only has to follow the hello, which is the
 * first message. The lock keeps the two senders apart, because a WebSocket takes one message at a time.
 */
public final class LeavingTransport implements Transport {
    private final Transport connection;
    private final ByteString farewell;
    private final ReentrantLock lock = new ReentrantLock();
    private boolean greeted;
    private boolean leaving;

    /** Wraps a connection that has sent nothing yet. */
    public LeavingTransport(Transport connection, ByteString farewell) {
        this.connection = connection;
        this.farewell = farewell;
    }

    /** Sends the farewell, or keeps it for after the hello. Only the first call has an effect. */
    public void leave() throws IOException, InterruptedException {
        lock.lockInterruptibly();
        try {
            if (greeted && !leaving) {
                connection.send(farewell);
            }
            leaving = true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void send(ByteString message) throws IOException, InterruptedException {
        lock.lockInterruptibly();
        try {
            connection.send(message);
            if (!greeted && leaving) {
                connection.send(farewell);
            }
            greeted = true;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public ByteString receive() throws IOException, InterruptedException {
        return connection.receive();
    }

    @Override
    public void close() {
        connection.close();
    }
}
