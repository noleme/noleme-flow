package com.noleme.flow.actor.generator;

/**
 * What a {@link Generator} also implements if its stream may start over within a run ({@link Next#restart()}): it can give
 * again what it gave and isn't done.
 * <p>
 * The streams that a join, a window or a wait relates start over together, so either all of their generators are rewindable, or
 * none is. That leaves out one that is only read by {@code Window.soFar(stream)}, or that only ends others. A stream that may
 * start over can't be accumulated whole either, as items would count twice: windows of it can. The run fails otherwise, as soon
 * as the generators are created. It also fails if a stream starts over after one of those has ended: a generator only ends once
 * the others can't start over any more.
 */
public interface Rewindable
{
    /**
     * Goes back to the first item that isn't done, or further. The runtime calls this before it asks for more, once nothing of
     * the streams that start over is in progress: the {@link Next.Item#onDone(Runnable) onDone} of an item given before that
     * won't run any more.
     * <p>
     * It runs on the runtime's own thread, as {@code onDone} does: it must be quick, and thread-safe. An exception fails the run.
     */
    void rewind() throws Exception;
}
