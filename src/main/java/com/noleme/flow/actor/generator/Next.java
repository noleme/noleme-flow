package com.noleme.flow.actor.generator;

/**
 * What one call to {@link Generator#next()} yields: an item, nothing this time, or the end of the stream.
 */
public sealed interface Next<O>
{
    /**
     * An item, which runs the stream's steps. Its value may be null.
     */
    record Item<O>(O value) implements Next<O> {}

    /**
     * No item from this call, and the stream goes on: for a record the generator drops, such as a header line or a
     * tombstone.
     */
    record Skip<O>() implements Next<O> {}

    /**
     * The stream has no more items.
     */
    record End<O>() implements Next<O> {}

    static <O> Next<O> item(O value)
    {
        return new Item<>(value);
    }

    static <O> Next<O> skip()
    {
        return new Skip<>();
    }

    static <O> Next<O> end()
    {
        return new End<>();
    }
}
