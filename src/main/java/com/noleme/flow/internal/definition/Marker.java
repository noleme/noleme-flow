package com.noleme.flow.internal.definition;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Watermarks;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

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

    /**
     * Starts an error branch. Its value is the failure of the step before it, if the branch handles this failure.
     *
     * @param type the type of the exceptions that the branch handles
     * @param condition checks whether the branch handles an exception of this type, based on the value of {@code other} if there
     *                  is one, or on the value the step was given otherwise; if empty, the branch handles all of them
     * @param other the node whose value is given to the condition
     */
    record Caught<I>(Class<? extends Exception> type, Optional<BiTransformer<?, Exception, Boolean>> condition, Optional<FlowOut<?>> other) implements Marker<DeadLetter<I>>
    {
        public Caught
        {
            Objects.requireNonNull(type, "type cannot be null");
        }

        /**
         * @return whether this branch handles all the failures that the next one would
         */
        public boolean covers(Caught<?> next)
        {
            return this.condition.isEmpty() && this.type.isAssignableFrom(next.type);
        }
    }
}
