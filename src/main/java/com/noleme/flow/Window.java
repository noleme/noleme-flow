package com.noleme.flow;

import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.node.Node;

import java.time.Duration;
import java.util.Objects;

/**
 * What another timed stream has around an item's time. How far around is part of the window: up to some time {@link #before}
 * it, up to some time {@link #after} it, or {@link #within} some time on both sides. The item's own time is always in it.
 * <ul>
 *     <li>{@code x.waitFor(window)} holds each item until all of its window has passed {@code other};</li>
 *     <li>{@code x.join(window.on(…), …)} pairs each item with every item of its window that has the same key;</li>
 *     <li>{@code x.join(window.latest().on(…), …)} pairs each item with the last of those, or with nothing if there is
 *     none. The item waits until all of its window has passed {@code other};</li>
 *     <li>{@code x.join(window.all().on(…), …)} pairs each item with all of those at once, as a list. It waits too;</li>
 *     <li>{@code x.join(window.soFar().on(…), …)} takes the last one without waiting, from what has arrived.</li>
 * </ul>
 * Without a distance, {@link #latest(FlowOut)} and {@link #soFar(FlowOut)} read the last value of all, however old: here
 * too, the first waits and the second doesn't.
 */
@Experimental
public sealed interface Window
{
    /**
     * @return how far before an item's time its window starts
     */
    Duration before();

    /**
     * @return how far after an item's time its window ends
     */
    Duration after();

    Node other();

    /**
     * What {@code other} has up to an item's time, from {@code distance} before it: never anything later than the item.
     */
    static <T> OfValues<T> before(Duration distance, FlowOut<T> other)
    {
        return new OfValues<>(distance, Duration.ZERO, other);
    }

    /**
     * What {@code other} has from an item's time on, up to {@code distance} after it: an order's payment, for instance.
     */
    static <T> OfValues<T> after(Duration distance, FlowOut<T> other)
    {
        return new OfValues<>(Duration.ZERO, distance, other);
    }

    /**
     * What {@code other} has from {@code distance} before an item's time to {@code distance} after it.
     */
    static <T> OfValues<T> within(Duration distance, FlowOut<T> other)
    {
        return new OfValues<>(distance, distance, other);
    }

    /**
     * A sink has no value to join with, but it can be waited for.
     */
    static OfSink before(Duration distance, Sink<?> other)
    {
        return new OfSink(distance, Duration.ZERO, other);
    }

    /**
     * @see #before(Duration, Sink)
     */
    static OfSink after(Duration distance, Sink<?> other)
    {
        return new OfSink(Duration.ZERO, distance, other);
    }

    /**
     * @see #before(Duration, Sink)
     */
    static OfSink within(Duration distance, Sink<?> other)
    {
        return new OfSink(distance, distance, other);
    }

    /**
     * The last value {@code other} has up to an item's time, however old: an exchange rate, for instance. The item waits
     * until {@code other} is past its time, which both streams need to have. If {@code other} brings little, give its time
     * a {@link Watermarks#idleAfter(Duration)}: otherwise the item waits for the next value.
     *
     * @see OfValues#latest() for the last value of a window, by key
     */
    static <T> Last<T> latest(FlowOut<T> other)
    {
        return new Last<>(other, true);
    }

    /**
     * The last value {@code other} has generated, among those that are there when the join runs. Nothing waits, and neither
     * stream needs a time. Which value is there depends on how the two streams advance, so two runs over the same items may
     * differ.
     *
     * @see OfValues#soFar() for the last value of a window, by key
     */
    static <T> Last<T> soFar(FlowOut<T> other)
    {
        return new Last<>(other, false);
    }

    /**
     * One window after another, each {@code size} long, for {@link FlowOut#accumulate(Tumbling, com.noleme.flow.actor.transformer.BiTransformer)}.
     */
    static Tumbling tumbling(Duration size)
    {
        return new Tumbling(size);
    }

    record OfSink(Duration before, Duration after, Sink<?> other) implements Window
    {
        public OfSink
        {
            check(before, after, other);
        }
    }

    record OfValues<T>(Duration before, Duration after, FlowOut<T> other) implements Window
    {
        public OfValues
        {
            check(before, after, other);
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

        /**
         * Takes only the last item of the window for each key, if there is one: the one with the highest time, then the one
         * generated last. An item that joins gets one result, whether something matches or not. It waits until the other
         * stream is past its window.
         */
        public LastOfValues<T> latest()
        {
            return new LastOfValues<>(this, true);
        }

        /**
         * Takes only the last item of the window for each key, as {@link #latest()} does, but among those that are there when
         * the join runs: nothing waits. What is there depends on how the two streams advance, so two runs over the same items
         * may differ.
         */
        public LastOfValues<T> soFar()
        {
            return new LastOfValues<>(this, false);
        }

        /**
         * Takes all the items of the window for each key at once, in order of time, then as they were generated: the lines of
         * an order, for instance. An item that joins gets one result, with an empty list if nothing matches. It waits until
         * the other stream is past its window.
         */
        public AllOfValues<T> all()
        {
            return new AllOfValues<>(this);
        }
    }

    /**
     * @param waits whether an item waits for the rest of its window
     */
    record LastOfValues<T>(OfValues<T> window, boolean waits)
    {
        public LastOfValues
        {
            Objects.requireNonNull(window, "window cannot be null");
        }

        /**
         * @see OfValues#on(Transformer, Transformer)
         */
        public <O, K> KeyedLast<O, T> on(Transformer<O, K> key, Transformer<T, K> otherKey)
        {
            return new KeyedLast<>(this.window.on(key, otherKey), this.waits);
        }
    }

    record AllOfValues<T>(OfValues<T> window)
    {
        public AllOfValues
        {
            Objects.requireNonNull(window, "window cannot be null");
        }

        /**
         * @see OfValues#on(Transformer, Transformer)
         */
        public <O, K> KeyedAll<O, T> on(Transformer<O, K> key, Transformer<T, K> otherKey)
        {
            return new KeyedAll<>(this.window.on(key, otherKey));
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

    /**
     * What each item reads of another stream, for one result: the item stays in its own stream, whereas the matches of a
     * {@link Keyed} make a new one.
     */
    sealed interface Lookup permits Last, KeyedLast, KeyedAll
    {
        FlowOut<?> other();
    }

    /**
     * The last value of all. There is none by key, as one value per key would stay in memory for ever.
     *
     * @param waits whether an item waits until the other stream is past its time
     */
    record Last<T>(FlowOut<T> other, boolean waits) implements Lookup
    {
        public Last
        {
            Objects.requireNonNull(other, "other cannot be null");
        }
    }

    /**
     * The last value of an item's key in its window.
     *
     * @param waits whether an item waits for the rest of its window
     */
    record KeyedLast<O, T>(Keyed<O, T> window, boolean waits) implements Lookup
    {
        public KeyedLast
        {
            Objects.requireNonNull(window, "window cannot be null");
        }

        @Override
        public FlowOut<T> other()
        {
            return this.window.window().other();
        }
    }

    /**
     * All the values of an item's key in its window. An item always waits for the rest of it.
     */
    record KeyedAll<O, T>(Keyed<O, T> window) implements Lookup
    {
        public KeyedAll
        {
            Objects.requireNonNull(window, "window cannot be null");
        }

        @Override
        public FlowOut<T> other()
        {
            return this.window.window().other();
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

    private static void check(Duration before, Duration after, Node other)
    {
        Objects.requireNonNull(before, "before cannot be null");
        Objects.requireNonNull(after, "after cannot be null");
        Objects.requireNonNull(other, "other cannot be null");
        if (before.isNegative() || after.isNegative())
            throw new IllegalArgumentException("a window's distance cannot be negative");
    }
}
