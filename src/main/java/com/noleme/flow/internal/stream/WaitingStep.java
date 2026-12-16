package com.noleme.flow.internal.stream;

import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.Queue;

/**
 * A step that needs other streams to be past the time of its item, and the items that wait before it.
 */
final class WaitingStep
{
    private final NodeId step;
    private final RelatedStream stream;
    private final List<Need> needs;
    private final Changes changes;
    /* Those with the earliest times can go first */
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
        private boolean isMet(RelatedItem item)
        {
            return this.gate.isIdle() || EventTime.isPast(this.gate.watermark(), item.time(), this.distance);
        }

        private boolean canBeMet(RelatedItem item)
        {
            return EventTime.isPast(this.gate.farthest(), item.time(), this.distance);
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
        if (this.isOver(item))
            return false;
        this.items.add(item);
        item.waits();
        return true;
    }

    /**
     * Lets the items go on that have what they need, and gives up on those that won't have it in this run.
     */
    void advance()
    {
        while (!this.items.isEmpty() && this.isOver(this.items.peek()))
        {
            var item = this.items.poll();
            item.waited();
            this.changes.add(new Change.Resumed(item, this.step));
        }

        if (this.needs.stream().allMatch(need -> need.gate.farthest().equals(EventTime.COMPLETE)))
            return;
        this.items.removeIf(item -> {
            if (this.needs.stream().allMatch(need -> need.isMet(item) || need.canBeMet(item)))
                return false;
            item.waited();
            this.changes.abandon(item, this.step);
            return true;
        });
    }

    private boolean isOver(RelatedItem item)
    {
        return this.needs.stream().allMatch(need -> need.isMet(item));
    }
}
