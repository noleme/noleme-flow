package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;

/**
 * A stream of a run: one per generator and scope it runs within.
 */
record StreamKey(NodeId generator, Scope parent)
{
    /**
     * @return the stream of an item
     */
    static StreamKey of(Scope.Item item)
    {
        return new StreamKey(item.generator(), item.parent());
    }

    /**
     * @return the stream of the item that a slot runs in, or opens
     */
    static StreamKey of(Slot slot)
    {
        return of((Scope.Item) slot.scope());
    }

    static StreamKey ofRoot(NodeId generator)
    {
        return new StreamKey(generator, Scope.ROOT);
    }

    /**
     * @return the slot that stands for the stream in {@link Command.Close}
     */
    Slot holder()
    {
        return new Slot(this.generator, this.parent);
    }

    boolean isRoot()
    {
        return this.parent instanceof Scope.Root;
    }

    @Override
    public String toString()
    {
        return "stream " + this.generator + " in " + this.parent;
    }
}
