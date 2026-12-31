package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Slot;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * The slots that are ready to run, oldest first, and those in flight.
 */
final class Dispatches
{
    private final Deque<Ready> ready = new ArrayDeque<>();
    /* When what is applied happened, for the slots that it makes ready */
    private long now;
    private final Set<Slot> inFlight = new LinkedHashSet<>();

    /**
     * @param since when nothing but the runtime kept it from running
     */
    record Ready(Slot slot, long since) {}

    void at(long now)
    {
        this.now = now;
    }

    void add(Slot slot)
    {
        this.ready.add(new Ready(slot, this.now));
    }

    /**
     * Takes back a slot that is ready, if it is.
     */
    void cancel(Slot slot)
    {
        this.ready.removeIf(ready -> ready.slot().equals(slot));
    }

    /**
     * @return the slots that are ready, oldest first
     */
    List<Slot> ready()
    {
        return this.ready.stream().map(Ready::slot).toList();
    }

    /**
     * @return the oldest ready slot, which is in flight from here on
     */
    Ready next()
    {
        var next = this.ready.remove();
        this.inFlight.add(next.slot());
        return next;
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
