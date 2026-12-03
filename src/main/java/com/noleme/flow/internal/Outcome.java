package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;

import java.util.Objects;

/**
 * How one execution of a step ended.
 */
public sealed interface Outcome
{
    Slot slot();

    /**
     * @param value the step's value: what its actor returned, null included, and null for a step that has none (a loader)
     */
    record Completed(Slot slot, Object value) implements Outcome
    {
        public Completed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * The actor asked to interrupt: the slot's dependents in the same scope are blocked, and the rest of the run goes on.
     */
    record Interrupted(Slot slot) implements Outcome
    {
        public Interrupted
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * @param error the actor's exception, as is
     */
    record Failed(Slot slot, Exception error) implements Outcome
    {
        public Failed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(error, "error cannot be null");
        }
    }

    /**
     * One activation of a generator, for the item slot {@code slot}: it opens that item, or it skips and the next
     * activation tries the same item again, or it ends the stream. The generator travels back so that the runtime can
     * keep it for the next activation.
     *
     * @param next what the generator yielded
     */
    record Generated(Slot slot, Generator<?> generator, Next<?> next) implements Outcome
    {
        public Generated
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(generator, "generator cannot be null");
            Objects.requireNonNull(next, "next cannot be null");
        }
    }
}
