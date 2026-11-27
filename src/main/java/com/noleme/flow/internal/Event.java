package com.noleme.flow.internal;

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
            case Outcome.Interrupted(var slot) -> new Ended(slot, Ending.INTERRUPTED);
            case Outcome.Failed(var slot, var error) -> new Aborted(slot, error);
            case Outcome.Generated(var slot, _, var item, var hasNext) -> new Activated(
                slot,
                item.map(i -> i instanceof Outcome.Completed ? ItemKind.VALUE : ItemKind.INTERRUPTED).orElse(ItemKind.NONE),
                hasNext
            );
        };
    }

    /**
     * The slot's step ran to its end.
     *
     * @param ending {@link Ending#COMPLETED} or {@link Ending#INTERRUPTED}; for a generator activation, only
     *               {@link Ending#INTERRUPTED}, when its supplier or its {@code hasNext()} interrupted, which ends its
     *               stream after the items it already generated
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
     * @param item what it generated
     * @param hasNext whether the generator may generate another item
     */
    record Activated(Slot slot, ItemKind item, boolean hasNext) implements Event
    {
        public Activated
        {
            Objects.requireNonNull(slot, "slot cannot be null");
            Objects.requireNonNull(item, "item cannot be null");
            if (item == ItemKind.NONE && hasNext)
                throw new IllegalArgumentException("a generator with nothing to generate can't have a next item: " + slot);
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

    enum ItemKind
    {
        /** A value: its item opens. */
        VALUE,
        /** {@code generate()} interrupted: the item takes an index, and holds nothing. */
        INTERRUPTED,
        /** A new generator had nothing to generate. */
        NONE,
    }
}
