package com.noleme.flow.internal;

import java.util.Objects;

/**
 * What the parallel scheduler asks of the loop that runs it.
 */
public sealed interface Command
{
    /**
     * Run a slot, with its inputs read from the heap: from its item's parent scope for a generator activation.
     *
     * @param items for an accumulator, how many items its stream generated, which is what {@code Heap.consumeAll}
     *              reads; 0 for any other step
     */
    record Dispatch(Slot slot, long items) implements Command
    {
        public Dispatch
        {
            Objects.requireNonNull(slot, "slot cannot be null");
        }
    }

    /**
     * Every slot of an item ended: its values can go, except those an accumulator still has to read.
     */
    record ItemClosed(Scope.Item scope) implements Command
    {
        public ItemClosed
        {
            Objects.requireNonNull(scope, "scope cannot be null");
        }
    }

    /**
     * A stream won't generate again: its generator can go.
     */
    record StreamClosed(NodeId generator, Scope parent) implements Command
    {
        public StreamClosed
        {
            Objects.requireNonNull(generator, "generator cannot be null");
            Objects.requireNonNull(parent, "parent cannot be null");
        }
    }
}
