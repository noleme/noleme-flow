package com.noleme.flow.internal.stream.progress;

import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.stream.StreamGroup;

import java.time.Instant;
import java.util.List;

/**
 * What the loop has to do for related streams, in the order {@link StreamGroup#next()} gives it.
 */
public sealed interface Change
{
    /**
     * Two items matched, which starts an item of the {@link Step.Match}'s stream.
     *
     * @param left the slot of the value that joins
     * @param right the slot of the one it joins with
     */
    record Matched(RelatedItem item, Slot left, Slot right) implements Change {}

    /**
     * A window closed, which starts an item of the {@link Step.AccumulateWindow}'s stream.
     *
     * @param start when the window starts
     * @param values the slots of its values, in generation order
     */
    record WindowClosed(RelatedItem item, Instant start, List<Slot> values) implements Change {}

    /**
     * What an item waited for has come: that step and those after it can run.
     */
    record Resumed(RelatedItem item, NodeId step) implements Change {}

    /**
     * What an item waits for won't come in this run: that step and those after it won't run, and the item is never done.
     */
    record Abandoned(RelatedItem item, NodeId step) implements Change {}

    /**
     * A window has no more use for a value.
     */
    record LetGo(Slot value) implements Change {}

    /**
     * A window lets go of a value that may have been needed: its item is never done.
     */
    record Dropped(Slot value) implements Change {}
}
