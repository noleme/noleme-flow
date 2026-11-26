package com.noleme.flow.internal;

import java.util.List;

/**
 * An element of a compiled flow's order: a single step, or a stream segment that runs as one unit.
 */
public sealed interface Unit
{
    record Single(NodeId step) implements Unit {}

    /**
     * A generator and the stream steps that run once per item, in order. The accumulators fed by the stream are
     * {@link Single} units that come after the segment.
     *
     * @param generator the step that generates the stream's items
     * @param steps the steps that run once per item, in an order that respects their requirements
     */
    record Segment(NodeId generator, List<NodeId> steps) implements Unit
    {
        public Segment
        {
            steps = List.copyOf(steps);
        }
    }
}
