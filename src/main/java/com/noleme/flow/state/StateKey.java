package com.noleme.flow.state;

import com.noleme.flow.annotation.Experimental;

import java.util.List;

/**
 * Where a value comes from: the step that produced it, and the stream item it ran for.
 *
 * @param step the step
 * @param item the item's position in each stream that encloses the step, outermost first: empty for a step that runs once
 *             per run, {@code [3]} in the fourth item of a stream, {@code [3, 7]} in the eighth item of a stream within it
 */
@Experimental
public record StateKey(StepId step, List<Long> item)
{
    public StateKey
    {
        item = List.copyOf(item);
    }
}
