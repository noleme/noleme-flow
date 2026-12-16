package com.noleme.flow.internal.stream.window;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.progress.Changes;
import com.noleme.flow.internal.stream.progress.RelatedItem;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * What a window keeps of one of the streams it relates.
 */
final class KeptSide
{
    private final Step.Side steps;
    private final Kept kept;
    private final Changes changes;

    /**
     * @param span where the items that may need one it keeps are, around that one's time
     */
    KeptSide(Step.Side steps, Step.Span span, Changes changes)
    {
        this.steps = steps;
        this.kept = new Kept(span);
        this.changes = changes;
    }

    Kept.Entry add(RelatedItem item, Object key)
    {
        return this.kept.add(item, key, item.time());
    }

    void addLatest(RelatedItem item, Object key)
    {
        this.kept.addLatest(item, key, item.time());
    }

    List<Kept.Entry> neededBy(RelatedItem item, Object key)
    {
        return this.kept.neededAt(key, item.time());
    }

    Optional<Kept.Entry> latestNeededBy(RelatedItem item, Object key)
    {
        return this.kept.latestNeededAt(key, item.time());
    }

    /**
     * Lets go of what no item to come can need.
     *
     * @param watermark how far the other stream is
     * @param isMatched whether an item that goes without having matched is told
     * @return whether there was anything
     */
    boolean expire(Instant watermark, boolean isMatched)
    {
        var expired = this.kept.expire(watermark);
        for (var entry : expired)
        {
            if (isMatched && !entry.matched)
                this.changes.unmatched(entry.item, this.steps.key());
            this.changes.release(this.slot(entry.item), true);
        }
        return !expired.isEmpty();
    }

    /**
     * Lets go of everything.
     *
     * @param isDone whether nothing more was to come of it, or it's cut short
     * @return whether there was anything
     */
    boolean release(boolean isDone)
    {
        var entries = this.kept.clear();
        entries.forEach(entry -> this.changes.release(this.slot(entry.item), isDone));
        return !entries.isEmpty();
    }

    boolean isEmpty()
    {
        return this.kept.isEmpty();
    }

    Slot slot(RelatedItem item)
    {
        return new Slot(this.steps.value(), item.scope());
    }
}
