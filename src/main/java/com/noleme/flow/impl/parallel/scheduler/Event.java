package com.noleme.flow.impl.parallel.scheduler;

import java.util.Optional;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.Step;

import java.time.Instant;
import java.util.Objects;

/**
 * What the parallel scheduler learns about a slot it dispatched. An event carries no value, apart from the key or the time
 * of an item, so the scheduler can run apart from the workers and from what they produce.
 */
public sealed interface Event
{
    Slot slot();

    /**
     * @param step the slot's step
     * @return what the scheduler learns from an outcome: how its slot ended, without its value, unless it tells a key
     */
    static Event of(Outcome outcome, Step step)
    {
        return switch (outcome) {
            case Outcome.Completed(var slot, var key) when step instanceof Step.ItemKey -> new Keyed(slot, key);
            case Outcome.Completed(var slot, _) -> new Ended(slot, Ending.COMPLETED);
            case Outcome.Timed(var slot, _, var time) -> new Timed(slot, time);
            case Outcome.Interrupted(var slot) -> new Ended(slot, Ending.INTERRUPTED);
            case Outcome.Failed(var slot, var error) -> new Aborted(slot, error);
            case Outcome.Generated(var slot, _, var next, var lane) -> new Activated(slot, switch (next) {
                case Next.Item<?> _ -> Yield.ITEM;
                case Next.Skip<?> _ -> Yield.SKIP;
                case Next.Stop<?> _ -> Yield.STOP;
                case Next.Restart<?> _ -> Yield.RESTART;
                case Next.End<?> _ -> Yield.END;
            }, lane);
        };
    }

    /**
     * The slot's step ran to its end.
     *
     * @param ending {@link Ending#COMPLETED} or {@link Ending#INTERRUPTED}; for a generator activation, only
     *               {@link Ending#INTERRUPTED}, when its supplier interrupted, which leaves its stream empty
     */
    record Ended(Slot slot, Ending ending) implements Event
    {
        public Ended
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(ending, "ending cannot be null");
            if (ending == Ending.BLOCKED || ending == Ending.ABANDONED)
                throw new IllegalArgumentException("a slot that ran can't end " + ending + ": " + slot);
        }
    }

    /**
     * A {@link Step.ItemTime} completed.
     */
    record Timed(Slot slot, Instant time) implements Event
    {
        public Timed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(time, "time cannot be null");
        }
    }

    /**
     * A {@link Step.ItemKey} completed.
     *
     * @param key what it told, which can be null
     */
    record Keyed(Slot slot, Object key) implements Event
    {
        public Keyed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * A generator activation ran.
     *
     * @param next what the generator yielded
     * @param lane if it's an item, its lane, if it has one
     */
    record Activated(Slot slot, Yield next, Optional<Object> lane) implements Event
    {
        public Activated(Slot slot, Yield next)
        {
            this(slot, next, Optional.empty());
        }

        public Activated
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(next, "next cannot be null");
        }
    }

    /**
     * The slot's dispatch ended without an outcome: its actor failed or threw an {@link Error}, or the dispatch was
     * rejected. It fails the run.
     *
     * @param cause what ended it, as is
     */
    record Aborted(Slot slot, Throwable cause) implements Event
    {
        public Aborted
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(cause, "cause cannot be null");
        }
    }

    /**
     * What an item or a stream held is closed, as {@link Command.Close} asked.
     */
    record Closed(Slot slot) implements Event
    {
        public Closed
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * What a generator activation yielded, without its value.
     */
    enum Yield
    {
        /** An item: it opens, and takes the stream's next index. */
        ITEM,
        /** Nothing this time: the next activation tries the same index again. */
        SKIP,
        /** The stream has no more items. */
        END,
        /** The stream won't generate again in this run, although it may have more items. */
        STOP,
        /** The stream, and those related to it, start over once nothing is left in progress. */
        RESTART,
    }
}
