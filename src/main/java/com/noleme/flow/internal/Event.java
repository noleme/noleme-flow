package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Next;

import java.util.Objects;

/**
 * What the parallel scheduler learns about a slot it dispatched. An event carries no value, so the scheduler can run
 * apart from the workers and from what they produce.
 */
public sealed interface Event
{
    Slot slot();

    /**
     * @return what the scheduler learns from an outcome: how its slot ended, without its value
     */
    static Event of(Outcome outcome)
    {
        return switch (outcome) {
            case Outcome.Completed(var slot, _) -> new Ended(slot, Ending.COMPLETED);
            case Outcome.Timed(var slot, _, _) -> new Ended(slot, Ending.COMPLETED);
            case Outcome.Interrupted(var slot) -> new Ended(slot, Ending.INTERRUPTED);
            case Outcome.Failed(var slot, var error) -> new Aborted(slot, error);
            case Outcome.Generated(var slot, _, var next) -> new Activated(slot, switch (next) {
                case Next.Item<?> _ -> Yield.ITEM;
                case Next.Skip<?> _ -> Yield.SKIP;
                case Next.End<?> _ -> Yield.END;
            });
            case Outcome.Stopped(var slot, _) -> new Activated(slot, Yield.END);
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
            if (ending == Ending.BLOCKED)
                throw new IllegalArgumentException("a slot that ran can't end blocked: " + slot);
        }
    }

    /**
     * A generator activation ran.
     *
     * @param next what the generator yielded
     */
    record Activated(Slot slot, Yield next) implements Event
    {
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
     * What a generator activation yielded, without its value.
     */
    enum Yield
    {
        /** An item: it opens, and takes the stream's next index. */
        ITEM,
        /** Nothing this time: the next activation tries the same index again. */
        SKIP,
        /** The stream won't generate again. */
        END,
    }
}
