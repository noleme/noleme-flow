package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.EventTime;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.internal.stream.progress.RelatedStream;

import java.time.Instant;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

/**
 * The windows of a {@link Step.AccumulateWindow}: each one keeps its items until the stream is past its end.
 */
public final class TumblingWindows implements Windowing
{
    private final Step.AccumulateWindow step;
    private final RelatedStream output;
    private final Gate input;
    private final Changes changes;
    /* The items of each window that isn't closed, by start, in generation order */
    private final NavigableMap<Instant, NavigableMap<Long, RelatedItem>> open = new TreeMap<>();

    public TumblingWindows(Step.AccumulateWindow step, RelatedStream output, Gate input, Changes changes)
    {
        this.step = step;
        this.output = output;
        this.input = input;
        this.changes = changes;
    }

    /**
     * An item has the value to accumulate. If it's behind its stream's watermark, it's taken in all the same if its window
     * is still open.
     *
     * @return whether the item is kept
     */
    public boolean add(RelatedItem item)
    {
        var start = EventTime.windowStart(item.time(), this.step.size());
        if (!this.endOf(start).isAfter(item.before()))
            return false;
        this.open.computeIfAbsent(start, _ -> new TreeMap<>()).put(item.index(), item);
        return true;
    }

    @Override
    public boolean advance()
    {
        if (this.output.isOver())
            return this.release(this.output.isComplete());

        boolean moved = false;
        var watermark = this.input.watermark();
        while (!this.open.isEmpty() && !this.endOf(this.open.firstKey()).isAfter(watermark))
        {
            this.closeFirst();
            moved = true;
        }
        this.output.follow(this.input.isIdle(), this.input.farthest());
        moved |= this.output.reach(watermark);
        if (this.input.isClosed())
        {
            this.output.end(this.input.isComplete());
            moved = true;
        }
        return moved;
    }

    private void closeFirst()
    {
        var window = this.open.pollFirstEntry();
        var values = window.getValue().values().stream()
            .map(this::slot)
            .toList()
        ;
        this.changes.add(new Change.WindowClosed(this.output.openAt(this.endOf(window.getKey()), Optional.empty()), window.getKey(), values));
        values.forEach(value -> this.changes.release(value, this.step.id(), true));
    }

    /**
     * @param isDone whether nothing more was to come of what is kept, or it's cut short
     * @return whether anything was kept
     */
    private boolean release(boolean isDone)
    {
        boolean isAny = !this.open.isEmpty();
        this.open.values().forEach(window -> window.values().forEach(item -> this.changes.release(this.slot(item), this.step.id(), isDone)));
        this.open.clear();
        return isAny;
    }

    private Instant endOf(Instant start)
    {
        return EventTime.plus(start, this.step.size());
    }

    private Slot slot(RelatedItem item)
    {
        return new Slot(this.step.input(), item.scope());
    }
}
