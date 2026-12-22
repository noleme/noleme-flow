package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Slot;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The slots that are ready to run, oldest first, and those in flight.
 */
final class Dispatches
{
    private final Deque<Slot> ready = new ArrayDeque<>();
    private final Set<Slot> inFlight = new LinkedHashSet<>();

    void add(Slot slot)
    {
        this.ready.add(slot);
    }

    /**
     * Takes back a slot that is ready, if it is.
     */
    void cancel(Slot slot)
    {
        this.ready.remove(slot);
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
     * An item or a stream is in flight until what it holds is closed, as any slot that a worker runs.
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
