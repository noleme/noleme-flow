package com.noleme.flow.actor.generator;

import java.util.Objects;
import java.util.Optional;

/**
 * What one call to {@link Generator#next()} yields: an item, nothing this time, nothing more in this run, or the end of the
 * stream.
 */
public sealed interface Next<O>
{
    /**
     * An item, which runs the stream's steps. Its value may be null.
     *
     * @param value the item's value
     * @param onDone what to run once the item is done, if anything
     */
    record Item<O>(O value, Optional<Runnable> onDone) implements Next<O>
    {
        public Item
        {
            Objects.requireNonNull(onDone, "onDone cannot be null");
        }

        /**
         * Runs {@code callback} once this item is done: once its steps have ended, and so has everything derived from it.
         * <ul>
         *     <li>How its steps ended doesn't matter, an interruption included.</li>
         *     <li>An item that went into an accumulation is done along with what accumulated it: the enclosing item, for a
         *     nested stream, or the whole run.</li>
         *     <li>An item whose value a join reads as the last one ({@code Window.latest}, {@code Window.soFar}) isn't done
         *     until a later one replaces it, or its window is over.</li>
         * </ul>
         * If the run fails first, or ends while the item is still held, the callback never runs.
         * <p>
         * It runs on the runtime's own thread, possibly during a call to {@code next()}: it must be quick, and only record
         * that the item is done, in a thread-safe way. An exception from it fails the run.
         *
         * @return this item, with that callback
         */
        public Item<O> onDone(Runnable callback)
        {
            return new Item<>(this.value, Optional.of(callback));
        }
    }

    /**
     * No item from this call, and the stream goes on: for a record the generator drops, such as a header line or a
     * tombstone, or when nothing has arrived yet.
     * <p>
     * The runtime calls {@code next()} again at once. A generator that has nothing yet waits first, up to a timeout of
     * its own, such as a poll's: otherwise the runtime spins.
     */
    record Skip<O>() implements Next<O> {}

    /**
     * No more items in this run, although another may have some: for a job that has read all there is of a topic.
     * <p>
     * The items already generated run all of their steps. For a timed stream, a window that isn't over isn't given as it is:
     * what it holds isn't done, and is left to another run.
     */
    record Stop<O>() implements Next<O> {}

    /**
     * No more items, in this run or any other: the stream is complete, and what is left of its windows is given. To stop for
     * now, return {@link #stop()}.
     */
    record End<O>() implements Next<O> {}

    /**
     * The stream starts over within the run: its source moved, say, and what isn't done will come again, from here or from
     * another process. It ends as with {@link Stop}, and so do the streams related to it. Once nothing of them is in progress,
     * their generators {@linkplain Rewindable#rewind() rewind}, and are asked again. What windows held is forgotten.
     * <p>
     * Only a {@link Rewindable} generator may return it. When streams that are related share their source, any of them has
     * to return it if it's asked first, even if it gave nothing yet: one that is ahead isn't asked until the others catch up.
     */
    record Restart<O>() implements Next<O> {}

    static <O> Item<O> item(O value)
    {
        return new Item<>(value, Optional.empty());
    }

    static <O> Next<O> skip()
    {
        return new Skip<>();
    }

    static <O> Next<O> stop()
    {
        return new Stop<>();
    }

    static <O> Next<O> end()
    {
        return new End<>();
    }

    static <O> Next<O> restart()
    {
        return new Restart<>();
    }
}
