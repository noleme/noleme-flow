package com.noleme.flow.actor.generator;

/**
 * Yields the items of one stream instance, one per call to {@link #next()}: a stream's supplier creates one generator
 * per value upstream.
 * <p>
 * After an {@link Next.Item} or a {@link Next.Skip}, the runtime calls {@code next()} again; after an {@link Next.End},
 * never. Calls are never concurrent, but may come from different threads, so a generator needs no locks but mustn't rely
 * on thread-local state. With a {@code maxParallelism} above 1, the steps of earlier items run while {@code next()} does.
 * <p>
 * An exception fails the run. An interruption ({@code InterruptionException}) ends the stream after the items already
 * generated, as a supplier that interrupts yields an empty stream. For a timed stream, it says that there may be more in
 * another run, while an {@link Next.End} says that there is nothing more.
 * <p>
 * A generator that is also {@link AutoCloseable} is closed by the runtime, once, however its stream or the run ends:
 * after the last {@link Next.Item#onDone(Runnable) onDone} of its items, or when the run fails or is interrupted. So it
 * owns what it closes: its supplier creates the resource, rather than capture one that other runs would share. Closing
 * isn't interrupted, and the run waits for it. If it fails, so does the run; if the run failed already, its exception is
 * suppressed.
 */
@FunctionalInterface
public interface Generator<O>
{
    /**
     * @return the next item, a skip, or the end of the stream; never null
     */
    Next<O> next() throws Exception;
}
