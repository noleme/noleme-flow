package com.noleme.flow.internal.definition;

import com.noleme.flow.Watermarks;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.transformer.Transformer;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * The actor of a node that passes its value through, and says something to the compiler.
 */
public sealed interface Marker<O> extends Transformer<O, O>
{
    @Override
    default O transform(O input)
    {
        return input;
    }

    /**
     * Gives its stream a time.
     */
    record Timed<O>(Transformer<O, Instant> time, Watermarks watermarks) implements Marker<O>
    {
        public Timed
        {
            Objects.requireNonNull(time, "time cannot be null");
            Objects.requireNonNull(watermarks, "watermarks cannot be null");
        }
    }

    /**
     * Waits for other nodes, which its node requires.
     */
    record Waiting<O>() implements Marker<O> {}

    /**
     * Goes on with another value when its input was skipped.
     */
    record Otherwise<O>(Extractor<O> fallback) implements Marker<O>
    {
        public Otherwise
        {
            Objects.requireNonNull(fallback, "fallback cannot be null");
        }
    }

    /**
     * Waits for a node of another stream, up to its own item's time plus {@code distance}.
     */
    record Held<O>(Duration distance) implements Marker<O> {}
}
