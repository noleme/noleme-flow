package com.noleme.flow.internal.execution;

import java.util.ArrayList;
import java.util.List;

/**
 * What the steps of a run opened ({@code open(…)}), until it is closed: with the item it was opened in, or with the run.
 * Owned by a single thread, the runtime's loop.
 */
public final class Resources implements AutoCloseable
{
    /* In the order they were opened: one may use those before it, which close after it */
    private final List<Closing> open = new ArrayList<>();

    /**
     * @param resource what the step opened
     */
    public void opened(Slot slot, Object resource)
    {
        this.open.add(new Closing(slot, (AutoCloseable) resource));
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
        if (this.open.isEmpty())
            return List.of();

        var closings = this.open.reversed().stream().filter(closing -> closing.slot().scope().equals(item)).toList();
        this.open.removeAll(closings);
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

    /**
     * Closes everything left on the calling thread, as the run ends.
     *
     * @throws StepFailure if closing one fails; the failures after the first are suppressed
     */
    @Override
    public void close() throws StepFailure
    {
        Closing.runAll(this.closedWithRun());
    }
}
