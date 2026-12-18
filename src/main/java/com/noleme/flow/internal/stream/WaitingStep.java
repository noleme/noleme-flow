package com.noleme.flow.internal.stream;

import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;

import java.time.Duration;
import java.util.ArrayDeque;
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
 * Items with the same lane run it one after the other, in generation order, whichever has what it needs first.
 */
final class WaitingStep
{
    private final NodeId step;
    private final RelatedStream stream;
    private final List<Need> needs;
    private final Changes changes;
    /* By lane, the item that is at the step, whether it waits or runs it, then those that wait for it to have run it */
    private final Map<Object, Queue<RelatedItem>> lanes = new HashMap<>();
    /* Those that only wait for other streams. The ones with the earliest times can go first */
    private final Queue<RelatedItem> items = new PriorityQueue<>(Comparator.comparing(RelatedItem::time).thenComparing(RelatedItem::index));

    WaitingStep(NodeId step, RelatedStream stream, List<Need> needs, Changes changes)
    {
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
     * @return whether it has to wait
     */
    boolean mustWait(RelatedItem item)
    {
        boolean isFirst = item.lane().map(lane -> this.enter(lane, item)).orElse(true);
        if (isFirst && this.isOver(item))
            return false;
        if (isFirst)
            this.items.add(item);
        item.waits();
        return true;
    }

    /**
     * @return whether no other item of the lane is at the step
     */
    private boolean enter(Object lane, RelatedItem item)
    {
        var atStep = this.lanes.computeIfAbsent(lane, _ -> new ArrayDeque<>());
        atStep.add(item);
        return atStep.size() == 1;
    }

    /**
     * An item ran the step, or won't: the next one of its lane only waits for other streams.
     */
    void passed(RelatedItem item)
    {
        var atStep = item.lane().map(this.lanes::get).orElse(null);
        /* Something else than this step kept it from getting there */
        if (atStep == null || atStep.peek() != item)
            return;
        atStep.remove();
        if (atStep.isEmpty())
            this.lanes.remove(item.lane().get());
        else
            this.items.add(atStep.peek());
    }

    /**
     * Lets the items go on that have what they need, and gives up on those that won't have it in this run.
     */
    void advance()
    {
        /* Giving up on an item brings the next one of its lane */
        do {
            while (!this.items.isEmpty() && this.isOver(this.items.peek()))
            {
                var item = this.items.poll();
                item.waited();
                this.changes.add(new Change.Resumed(item, this.step));
            }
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
