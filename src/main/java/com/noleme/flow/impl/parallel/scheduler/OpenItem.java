package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * An item, until each of its slots ended and each stream it starts closed.
 */
final class OpenItem
{
    private final Scope.Item scope;
    /* The items of its stream with the same one run one at a time */
    private final Optional<Object> lane;
    /* The item in its group, if its stream is related to others */
    private final Optional<RelatedItem> related;
    /* What its first slot reads, until it's dispatched, if the item is made from those of other streams */
    private Optional<Command.Reads> madeFrom;
    /* How many of its slots haven't ended, and of the streams it starts haven't closed */
    private int unfinished;
    /* If some steps wait for other streams, how many of its slots do, and how many are released, nested ones included */
    private int waiting;
    private int running;
    /* Whether it counts against its stream's cap, and what it runs once it does (again) */
    private boolean isPlaced = true;
    private final List<Slot> returning = new ArrayList<>();

    OpenItem(Scope.Item scope, Optional<Object> lane, Optional<RelatedItem> related, Optional<Command.Reads> madeFrom, int unfinished)
    {
        this.scope = scope;
        this.lane = lane;
        this.related = related;
        this.madeFrom = madeFrom;
        this.unfinished = unfinished;
    }

    Scope.Item scope()
    {
        return this.scope;
    }

    Optional<Object> lane()
    {
        return this.lane;
    }

    Optional<RelatedItem> related()
    {
        return this.related;
    }

    /**
     * @return what its first slot reads: only once, as it's then dispatched
     */
    Command.Reads takeMadeFrom()
    {
        var reads = this.madeFrom.orElseThrow();
        this.madeFrom = Optional.empty();
        return reads;
    }

    /**
     * One of its slots ended, or a stream it started closed.
     *
     * @return whether it was the last one
     */
    boolean finishOne()
    {
        return --this.unfinished == 0;
    }

    /**
     * One of its slots starts, or stops waiting for another stream.
     */
    void slotWaits()
    {
        this.waiting++;
    }

    void slotWaited()
    {
        this.waiting--;
    }

    /**
     * One of its slots is released, then has ended.
     */
    void slotReleased()
    {
        this.running++;
    }

    void slotEnded()
    {
        this.running--;
    }

    /**
     * @return whether nothing happens in it until another stream goes on
     */
    boolean isResting()
    {
        return this.running == 0 && this.waiting > 0;
    }

    boolean isPlaced()
    {
        return this.isPlaced;
    }

    void leavePlace()
    {
        this.isPlaced = false;
    }

    /**
     * Keeps a slot until the item has a place again.
     *
     * @return whether it's the first one
     */
    boolean defer(Slot slot)
    {
        this.returning.add(slot);
        return this.returning.size() == 1;
    }

    /**
     * Has a place again.
     *
     * @return the slots that it can run
     */
    List<Slot> takePlace()
    {
        this.isPlaced = true;
        var slots = List.copyOf(this.returning);
        this.returning.clear();
        return slots;
    }
}
