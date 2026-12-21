package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.Gate;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.time.Duration;
import java.util.Optional;

/**
 * The window of a {@link Step.CombineLatestWithin}: the latest item of each key, and those before it that an item on its way
 * may need.
 */
public final class LatestWindow implements Windowing
{
    private final NodeId step;
    /* Where the items that read are, and where those that are read are */
    private final Gate readers;
    private final Gate read;
    private final KeptSide latest;
    private final boolean waits;
    private final Duration after;

    public LatestWindow(Step.CombineLatestWithin step, Gate readers, Gate read, Changes changes)
    {
        this.step = step.id();
        this.readers = readers;
        this.read = read;
        this.latest = new KeptSide(step.latest(), step.span().reversed(), changes);
        this.waits = step.waits();
        this.after = step.span().after();
    }

    public void limitStreams()
    {
        this.read.stream().lookedIntoBy(this.readers.stream(), this.after, this.waits);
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
        this.latest.addLatest(item, key);
        return true;
    }

    /**
     * @return the slot of the value that the item reads
     */
    public Optional<Slot> latestFor(RelatedItem item)
    {
        return this.latest.latestNeededBy(item, item.takeKey(this.step))
            .map(entry -> this.latest.slot(entry.item))
        ;
    }

    @Override
    public boolean advance()
    {
        boolean moved = this.latest.expire(this.readers.seenFrom(this.read), false);
        return this.readers.isCutShort() ? moved | this.latest.release(false) : moved;
    }
}
