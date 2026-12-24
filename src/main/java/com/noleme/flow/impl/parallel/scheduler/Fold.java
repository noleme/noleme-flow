package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Slot;

/**
 * How far an accumulator that takes the items of a stream one by one has got. It gets them in batches, one at a time.
 */
final class Fold
{
    private final Slot slot;
    /* Its latest batch, and whether it isn't added yet */
    private Command.Reads.Batch batch = new Command.Reads.Batch(0, 0, false);
    private boolean isAdding;

    Fold(Slot slot)
    {
        this.slot = slot;
    }

    Slot slot()
    {
        return this.slot;
    }

    Command.Reads.Batch batch()
    {
        return this.batch;
    }

    boolean isAdding()
    {
        return this.isAdding;
    }

    /**
     * @param over how many items of the stream are over, in a row
     * @return how many of them it hasn't got yet
     */
    long waiting(long over)
    {
        return over - this.batch.to();
    }

    /**
     * Gives it the items that come next, up to an index.
     */
    void give(long to, boolean isLast)
    {
        this.batch = new Command.Reads.Batch(this.batch.to(), to, isLast);
        this.isAdding = true;
    }

    void added()
    {
        this.isAdding = false;
    }
}
