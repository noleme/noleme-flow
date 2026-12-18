package com.noleme.flow.impl.parallel.scheduler;

import java.util.HashMap;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Whose turn it is among the items of a stream that have the same lane: they run one at a time, in generation order. An item
 * without a lane always has its turn.
 */
final class Lanes
{
    private final Map<Object, Lane> lanes = new HashMap<>();
    private int waiting;

    /**
     * @return whether it's the item's turn. Otherwise it waits for it, behind those generated before it
     */
    boolean enter(OpenItem item)
    {
        if (item.lane().isEmpty())
            return true;
        var lane = this.lanes.computeIfAbsent(item.lane().get(), _ -> new Lane(item));
        if (lane.current == item)
            return true;
        if (lane.next.putIfAbsent(item.scope().index(), item) == null)
            this.waiting++;
        return false;
    }

    /**
     * An item is over, or only waits for another stream.
     *
     * @return the item whose turn comes, if that frees its lane for one
     */
    Optional<OpenItem> leave(OpenItem item)
    {
        var lane = item.lane().map(this.lanes::get).orElse(null);
        if (lane == null)
            return Optional.empty();
        if (lane.current != item)
        {
            if (lane.next.remove(item.scope().index()) != null)
                this.waiting--;
            return Optional.empty();
        }

        if (lane.next.isEmpty())
        {
            this.lanes.remove(item.lane().get());
            return Optional.empty();
        }
        lane.current = lane.next.pollFirstEntry().getValue();
        this.waiting--;
        return Optional.of(lane.current);
    }

    /**
     * @return how many items wait for their turn
     */
    int waiting()
    {
        return this.waiting;
    }

    private static final class Lane
    {
        private OpenItem current;
        private final NavigableMap<Long, OpenItem> next = new TreeMap<>();

        private Lane(OpenItem current)
        {
            this.current = current;
        }
    }
}
