package com.noleme.flow.internal.stream.progress;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.SequencedSet;

/**
 * Who is next at a step, among the items of a stream that have the same lane: they go through it in the order in which they
 * were generated, those that don't run it included.
 */
public final class LaneOrder
{
    /* For each lane, the items that aren't past the step */
    private final Map<Object, SequencedSet<RelatedItem>> lanes = new HashMap<>();

    void opened(RelatedItem item)
    {
        item.lane().ifPresent(lane -> this.lanes.computeIfAbsent(lane, _ -> new LinkedHashSet<>()).add(item));
    }

    /**
     * @return whether each item before it in its lane, if it has one, is past the step
     */
    public boolean isNext(RelatedItem item)
    {
        return item.lane().map(this.lanes::get).map(items -> items.getFirst() == item).orElse(true);
    }

    /**
     * An item is past the step: it ran it, or never will.
     *
     * @return the item whose turn it is because of that
     */
    public Optional<RelatedItem> passed(RelatedItem item)
    {
        var items = item.lane().map(this.lanes::get).orElse(null);
        if (items == null)
            return Optional.empty();
        boolean wasNext = items.getFirst() == item;
        items.remove(item);
        if (items.isEmpty())
            this.lanes.remove(item.lane().get());
        return wasNext && !items.isEmpty() ? Optional.of(items.getFirst()) : Optional.empty();
    }
}
