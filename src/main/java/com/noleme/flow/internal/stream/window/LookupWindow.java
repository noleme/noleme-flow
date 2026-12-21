package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.time.Duration;
import java.util.List;

/**
 * The window of a {@link Step.CombineWithin}: what an item on its way may need of the other stream. That's the latest item of
 * each key and some of those before it, or every item if it takes them all.
 */
public final class LookupWindow implements Windowing
{
    private final NodeId step;
    /* Where the items that read are, and where those that are read are */
    private final Gate readers;
    private final Gate read;
    private final KeptSide kept;
    private final Step.Taken taken;
    private final Duration after;

    public LookupWindow(Step.CombineWithin step, Gate readers, Gate read, Changes changes)
    {
        this.step = step.id();
        this.readers = readers;
        this.read = read;
        this.kept = new KeptSide(step.read(), step.span().reversed(), changes);
        this.taken = step.taken();
        this.after = step.span().after();
    }

    public void limitStreams()
    {
        this.read.stream().lookedIntoBy(this.readers.stream(), this.after, this.taken.waits());
    }

    /**
     * The key that an item will read is known.
     *
     * @return whether the item is kept
     */
    public boolean addReader(RelatedItem item, Object key)
    {
        item.setKey(this.step, key);
        return false;
    }

    /**
     * The key of an item to read is known.
     *
     * @return whether the item is kept
     */
    public boolean add(RelatedItem item, Object key)
    {
        if (item.isLate())
            return false;
        if (this.taken == Step.Taken.ALL)
            this.kept.add(item, key);
        else
            this.kept.addLatest(item, key);
        return true;
    }

    /**
     * @return the slots of the values that the item reads, in order of time, then in generation order: one at most, unless it
     *         takes them all
     */
    public List<Slot> readBy(RelatedItem item)
    {
        var key = item.takeKey(this.step);
        if (this.taken != Step.Taken.ALL)
            return this.kept.latestNeededBy(item, key).map(entry -> List.of(this.kept.slot(entry.item))).orElse(List.of());
        return this.kept.neededBy(item, key).stream()
            .map(entry -> this.kept.slot(entry.item))
            .toList()
        ;
    }

    @Override
    public boolean advance()
    {
        boolean moved = this.kept.expire(this.readers.seenFrom(this.read), false);
        return this.readers.isCutShort() ? moved | this.kept.release(false) : moved;
    }
}
