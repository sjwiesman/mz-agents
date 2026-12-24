package com.materialize.workflows.internal;

import com.materialize.workflows.internal.host.Input;
import com.materialize.workflows.internal.host.Output;

/**
 * One session of the worker core, as sdk-core/proto/README.md defines it. Calls never overlap, and that
 * includes {@link #close}. No call does I/O or runs a callback.
 */
public interface Core extends AutoCloseable {
    /** The output of opening the session. It is {@code Closed} if the core refused the artifact. */
    Output opened();

    /**
     * Applies one input.
     *
     * @throws IllegalStateException if the core itself failed. Only {@link #close} is useful then
     */
    Output step(Input input);

    /** Releases the session. Closing it again does nothing. */
    @Override
    void close();
}
