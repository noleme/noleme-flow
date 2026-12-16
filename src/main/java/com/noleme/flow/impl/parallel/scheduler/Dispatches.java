package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Slot;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The slots that are ready to run, oldest first, and those in flight, under the run's cap.
 */
final class Dispatches
{
    private final int maxConcurrency;
    private final Deque<Slot> ready = new ArrayDeque<>();
    private final Set<Slot> inFlight = new LinkedHashSet<>();

    /**
     * @param maxConcurrency how many slots may be in flight at once
     */
    Dispatches(int maxConcurrency)
    {
        this.maxConcurrency = maxConcurrency;
    }

    void add(Slot slot)
    {
        this.ready.add(slot);
    }

    void addAll(Collection<Slot> slots)
    {
        this.ready.addAll(slots);
    }

    /**
     * Takes back a slot that is ready, if it is.
     */
    void cancel(Slot slot)
    {
        this.ready.remove(slot);
    }

    /**
     * @return whether a slot is ready, and one more can be in flight
     */
    boolean hasNext()
    {
        return !this.ready.isEmpty() && this.inFlight.size() < this.maxConcurrency;
    }

    /**
     * @return the oldest ready slot, which is in flight from here on
     */
    Slot next()
    {
        var slot = this.ready.remove();
        this.inFlight.add(slot);
        return slot;
    }

    /**
     * An item or a stream is in flight until what it holds is closed, as any slot that a worker runs. The cap doesn't hold it
     * back.
     */
    void close(Slot holder)
    {
        this.inFlight.add(holder);
    }

    /**
     * @return whether the slot was in flight, which it isn't any more
     */
    boolean land(Slot slot)
    {
        return this.inFlight.remove(slot);
    }

    boolean isInFlight(Slot slot)
    {
        return this.inFlight.contains(slot);
    }

    boolean isAnyInFlight()
    {
        return !this.inFlight.isEmpty();
    }

    boolean isAnyReady()
    {
        return !this.ready.isEmpty();
    }
}
