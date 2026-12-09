package com.noleme.flow;

import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.node.Node;

import java.time.Duration;
import java.util.Objects;

/**
 * What another timed stream has around an item's time: from {@code distance} before it to {@code distance} after it.
 * <ul>
 *     <li>{@code x.waitFor(within(d, other))} holds each item until all of it has passed {@code other};</li>
 *     <li>{@code x.join(within(d, other).on(…), …)} pairs each item with every item of it that has the same key;</li>
 *     <li>{@code x.join(Latest.of(within(d, other).on(…)), …)} pairs each item with the last of those up to its time, if
 *     any.</li>
 * </ul>
 */
@Experimental
public sealed interface Window
{
    Duration distance();

    Node other();

    static <T> OfValues<T> within(Duration distance, FlowOut<T> other)
    {
        return new OfValues<>(distance, other);
    }

    /**
     * A sink has no value to join with, but it can be waited for.
     */
    static OfSink within(Duration distance, Sink<?> other)
    {
        return new OfSink(distance, other);
    }

    /**
     * One window after another, each {@code size} long, for {@link FlowOut#accumulate(Tumbling, com.noleme.flow.actor.transformer.BiTransformer)}.
     */
    static Tumbling tumbling(Duration size)
    {
        return new Tumbling(size);
    }

    record OfSink(Duration distance, Sink<?> other) implements Window
    {
        public OfSink
        {
            check(distance, other);
        }
    }

    record OfValues<T>(Duration distance, FlowOut<T> other) implements Window
    {
        public OfValues
        {
            check(distance, other);
        }

        /**
         * Keeps the items whose key equals the joined item's. Keys are compared with {@code equals}, and null is one. An
         * array only equals itself, so a key that is one fails the run.
         *
         * @param key the key of the item that joins
         * @param otherKey the key of the other stream's items
         */
        public <O, K> Keyed<O, T> on(Transformer<O, K> key, Transformer<T, K> otherKey)
        {
            return new Keyed<>(this, key, otherKey);
        }
    }

    /**
     * Not a {@code Window} itself: a watermark isn't kept per key, so there is no waiting for one key.
     */
    record Keyed<O, T>(OfValues<T> window, Transformer<O, ?> key, Transformer<T, ?> otherKey)
    {
        public Keyed
        {
            Objects.requireNonNull(window, "window cannot be null");
            Objects.requireNonNull(key, "key cannot be null");
            Objects.requireNonNull(otherKey, "otherKey cannot be null");
        }
    }

    record Tumbling(Duration size)
    {
        public Tumbling
        {
            Objects.requireNonNull(size, "size cannot be null");
            if (!size.isPositive())
                throw new IllegalArgumentException("size must be positive");
        }
    }

    private static void check(Duration distance, Node other)
    {
        Objects.requireNonNull(distance, "distance cannot be null");
        Objects.requireNonNull(other, "other cannot be null");
        if (distance.isNegative())
            throw new IllegalArgumentException("distance cannot be negative");
    }
}
