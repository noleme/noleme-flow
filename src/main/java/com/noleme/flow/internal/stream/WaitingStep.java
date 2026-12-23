package com.noleme.flow.internal.stream;

import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.LaneOrder;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.stream.Collectors;

/**
 * A step that needs other streams to be past the time of its item, and the items that wait before it.
 * <p>
 * Items with the same lane go through it one after the other, in generation order, whichever has what it needs first. So does
 * one that doesn't run it, if something goes on after it: it would overtake those that wait.
 */
final class WaitingStep
{
    private final NodeId step;
    private final RelatedStream stream;
    private final List<Need> needs;
    private final Changes changes;
    private final LaneOrder order = new LaneOrder();
    /* Those that wait for an earlier item of their lane, and whether they then need other streams */
    private final Map<RelatedItem, Boolean> behind = new HashMap<>();
    /* Whether something can go on after the step for an item that doesn't run it, which then waits for its turn too */
    private final boolean isSkippedInOrder;
    /* Those that only wait for other streams. The ones with the earliest times can go first */
    private final Queue<RelatedItem> items = new PriorityQueue<>(Comparator.comparing(RelatedItem::time).thenComparing(RelatedItem::index));

    WaitingStep(NodeId step, RelatedStream stream, List<Need> needs, boolean isSkippedInOrder, Changes changes)
    {
        stream.add(this.order);
        this.isSkippedInOrder = isSkippedInOrder;
        this.step = step;
        this.stream = stream;
        this.needs = needs;
        this.changes = changes;
    }

    /**
     * Another stream has to be past an item's time, at that step, by that much.
     */
    record Need(Gate gate, Duration distance)
    {
        /**
         * Nothing older is expected of a stream that is idle, but what comes after the item may still happen: that takes as long
         * as it takes.
         */
        private boolean isMet(RelatedItem item)
        {
            if (!this.gate.isIdle())
                return EventTime.isPast(this.gate.watermark(), item.time(), this.distance);
            return this.distance.isZero()
                || item.stream().isComplete()
                || EventTime.isPast(this.gate.watermark(), item.time(), this.distance)
                || EventTime.isPast(EventTime.max(item.stream().elapsed(), this.gate.stream().elapsed()), item.time(), this.distance)
            ;
        }

        private boolean canBeMet(RelatedItem item)
        {
            return !this.isLeftToNextRun(item.stream()) && EventTime.isPast(this.gate.farthest(), item.time(), this.distance);
        }

        /**
         * @return whether any item could wait for it in vain
         */
        private boolean canBeMissed(RelatedStream stream)
        {
            return this.isLeftToNextRun(stream) || !this.gate.farthest().equals(EventTime.COMPLETE);
        }

        /* A stream that stopped isn't kept waiting by one that is quiet, which may go on for ever */
        private boolean isLeftToNextRun(RelatedStream stream)
        {
            return this.gate.isIdle() && stream.isOver() && !stream.isComplete();
        }
    }

    /**
     * What is read of its stream further than that would only wait here.
     */
    void limitStreams()
    {
        this.needs.forEach(need -> this.stream.limit(need.gate.stream(), need.distance));
    }

    /**
     * An item is there.
     *
     * @param isSkipped whether it won't run the step, as something before it was skipped
     * @return whether it has to wait
     */
    boolean mustWait(RelatedItem item, boolean isSkipped)
    {
        if (isSkipped && !this.isSkippedInOrder)
            return false;

        /* Without a time, it relates to nothing */
        boolean needsOthers = !isSkipped && item.hasTime();
        if (!this.order.isNext(item))
            this.behind.put(item, needsOthers);
        else if (needsOthers && !this.isOver(item))
            this.items.add(item);
        else
            return false;
        item.waits();
        return true;
    }

    /**
     * An item ran the step, or won't: the next one of its lane doesn't wait for it any more.
     */
    void passed(RelatedItem item)
    {
        this.order.passed(item).filter(this.behind::containsKey).ifPresent(next -> {
            if (this.behind.remove(next))
                this.items.add(next);
            else
                this.resume(next);
        });
    }

    private void resume(RelatedItem item)
    {
        item.waited();
        this.changes.add(new Change.Resumed(item, this.step));
    }

    /**
     * Lets the items go on that have what they need, and gives up on those that won't have it in this run.
     */
    void advance()
    {
        /* Giving up on an item brings the next one of its lane */
        do {
            while (!this.items.isEmpty() && this.isOver(this.items.peek()))
                this.resume(this.items.poll());
        }
        while (this.giveUp());
    }

    /**
     * @return whether there was any reason to
     */
    private boolean giveUp()
    {
        if (this.items.isEmpty() || this.needs.stream().noneMatch(need -> need.canBeMissed(this.stream)))
            return false;
        var hopeless = this.items.stream().filter(item -> !this.needs.stream().allMatch(need -> need.isMet(item) || need.canBeMet(item))).collect(Collectors.toCollection(LinkedHashSet::new));
        this.items.removeIf(hopeless::contains);
        for (var item : hopeless)
        {
            item.waited();
            this.changes.abandon(item, this.step);
            this.passed(item);
        }
        return !hopeless.isEmpty();
    }

    private boolean isOver(RelatedItem item)
    {
        return this.needs.stream().allMatch(need -> need.isMet(item));
    }
}
