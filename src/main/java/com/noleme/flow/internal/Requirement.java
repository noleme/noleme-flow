package com.noleme.flow.internal;

import java.util.Objects;
import java.util.Optional;

/**
 * Something a step waits for before it runs: a required step, classified by where that step runs relative to the
 * step that waits. A generator waits in the scope its stream runs within, since its requirements are met before its
 * stream starts.
 * <p>
 * The required step is one of the waiting step's inputs, or a step it waits for through {@code waitFor(…)} and whose
 * value it ignores. Either way, a required step of the same scope or of an enclosing one that ends without completing
 * blocks the waiting step.
 */
public sealed interface Requirement
{
    /**
     * @return the required step
     */
    NodeId step();

    /**
     * The required step runs in the waiting step's own scope: the same item for two steps of a stream, the same scope
     * otherwise.
     *
     * @param step the required step
     */
    record SameScope(NodeId step) implements Requirement {}

    /**
     * The waiting step runs once per item of a stream, and the required step runs once in a scope enclosing that item:
     * every item within that scope waits for that one slot.
     *
     * @param step the required step
     * @param level the generator whose item, among those enclosing the waiting step, the required step runs in; empty
     *              for the root scope
     */
    record Enclosing(NodeId step, Optional<NodeId> level) implements Requirement
    {
        public Enclosing
        {
            Objects.requireNonNull(step, "step cannot be null");
            Objects.requireNonNull(level, "level cannot be null");
        }
    }

    /**
     * The required step runs once per item of a stream that doesn't enclose the waiting step: the waiting step, an
     * accumulator, waits for the instance of that stream that runs in its own scope to close. A stream's closing never
     * blocks anything, so an accumulator is never blocked.
     *
     * @param step the required step
     * @param generator the generator of the stream it runs in
     */
    record StreamClosed(NodeId step, NodeId generator) implements Requirement {}
}
