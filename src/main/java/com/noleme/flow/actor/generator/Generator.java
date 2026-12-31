package com.noleme.flow.actor.generator;

import com.noleme.flow.Endable;

/**
 * Yields the items of one stream instance, one per call to {@link #next()}: a stream's supplier creates one generator
 * per value upstream.
 * <p>
 * After an {@link Next.Item}, a {@link Next.Skip} or a {@link Next.Restart}, the runtime calls {@code next()} again; after an
 * {@link Next.End} or a {@link Next.Stop}, never. Calls are never concurrent, but may come from different threads, so a
 * generator needs no locks but mustn't rely on thread-local state. With a {@code maxParallelism} above 1, the steps of earlier items run while {@code next()} does.
 * <p>
 * An exception fails the run. An interruption ({@code InterruptionException}) is the same as a {@link Next.Stop}, and a
 * supplier that interrupts yields an empty stream.
 * <p>
 * A generator that is also {@link AutoCloseable} is closed by the runtime, once, however its stream or the run ends:
 * after the last {@link Next.Item#onDone(Runnable) onDone} of its items, or when the run fails or is interrupted. So it
 * owns what it closes: its supplier creates the resource, rather than capture one that other runs would share. Closing
 * isn't interrupted, and the run waits for it. If it fails, so does the run; if the run failed already, its exception is
 * suppressed.
 * <p>
 * A generator that is also {@link Rewindable} may ask for its stream to start over within the run, and one that is also
 * {@link Endable} is notified when the run has to end.
 */
@FunctionalInterface
public interface Generator<O>
{
    /**
     * @return the next item, a skip, a stop, or the end of the stream; never null
     */
    Next<O> next() throws Exception;
}
