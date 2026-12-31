package com.noleme.flow.internal.execution;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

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
     * An accumulation added some of its items, and has more to come: its slot isn't over.
     *
     * @param state what it has added up so far, which only the next ones can change
     */
    record Folded(Slot slot, Object state) implements Outcome
    {
        public Folded
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * The actor asked to interrupt: the slot's dependents in the same scope are blocked, and the rest of the run goes on.
     *
     * @param absorbed what the actor failed with, if it interrupts instead of failing the run
     */
    record Interrupted(Slot slot, Optional<Throwable> absorbed) implements Outcome
    {
        public Interrupted
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(absorbed, "absorbed cannot be null");
        }

        public Interrupted(Slot slot)
        {
            this(slot, Optional.empty());
        }
    }

    /**
     * The actor failed, and an error branch handles the failure. The slots that depend on this one are blocked as they would be
     * after an interruption, including its other error branches.
     *
     * @param start the {@link Step.Caught} at the start of the branch
     * @param letter the value of this first step
     */
    record Caught(Slot slot, NodeId start, DeadLetter<Object> letter) implements Outcome
    {
        public Caught
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(start, "start cannot be null");
            Objects.requireNonNull(letter, "letter cannot be null");
        }

        /**
         * @return the slot of the branch's first step, which is in the same scope as the step that failed
         */
        public Slot branch()
        {
            return new Slot(this.start, this.slot.scope());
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
     * activation tries the same item again, or it ends the stream, for this run or for good. The generator travels back so that the runtime can
     * keep it for the next activation.
     *
     * @param next what the generator yielded
     * @param lane if it's an item, its lane, if it has one
     */
    record Generated(Slot slot, Generator<?> generator, Next<?> next, Optional<Object> lane) implements Outcome
    {
        public Generated(Slot slot, Generator<?> generator, Next<?> next)
        {
            this(slot, generator, next, Optional.empty());
        }

        public Generated
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(generator, "generator cannot be null");
            Objects.requireNonNull(next, "next cannot be null");
        }
    }

    /**
     * A step that tells the time of its item completed.
     *
     * @param value the step's value, which is its input's
     */
    record Timed(Slot slot, Object value, Instant time) implements Outcome
    {
        public Timed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(time, "time cannot be null");
        }
    }
}
