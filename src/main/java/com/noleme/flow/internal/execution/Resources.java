package com.noleme.flow.internal.execution;

import java.util.ArrayList;
import java.util.List;

/**
 * What the steps of a run opened ({@code open(…)}), until it is closed: with the item it was opened in, or with the run.
 * Owned by a single thread, the runtime's loop.
 */
public final class Resources
{
    /* In the order they were opened: one may use those before it, which close after it */
    private final List<Closing> open = new ArrayList<>();
    private final RunSignal signal;

    /**
     * @param signal notifies the resources that are {@code Endable} when the run has to end, for as long as they are open
     */
    public Resources(RunSignal signal)
    {
        this.signal = signal;
    }

    /**
     * @param resource what the step opened
     */
    public void opened(Slot slot, Object resource)
    {
        this.open.add(new Closing(slot, this.signal.opened(slot.step(), (AutoCloseable) resource)));
    }

    public boolean isOpenIn(Scope.Item item)
    {
        return this.open.stream().anyMatch(closing -> closing.slot().scope().equals(item));
    }

    /**
     * To call once every step of an item is over.
     *
     * @return what to close, in order, which this forgets
     */
    public List<Closing> closedWith(Scope.Item item)
    {
        List<Closing> closings = List.of();
        /* Run once per item: what the run itself opened stays, and costs nothing more than a look */
        for (int i = this.open.size() - 1; i >= 0; i--)
        {
            if (!this.open.get(i).slot().scope().equals(item))
                continue;
            if (closings.isEmpty())
                closings = new ArrayList<>();
            /* In this order: if memory runs out, what isn't closed here is closed with the run */
            closings.add(this.open.get(i));
            this.open.remove(i);
        }
        return closings;
    }

    /**
     * To call once the run ended, and its generators closed, since they may read what is left.
     *
     * @return what to close, in order, which this forgets
     */
    public List<Closing> closedWithRun()
    {
        var closings = List.copyOf(this.open.reversed());
        this.open.clear();
        return closings;
    }
}
