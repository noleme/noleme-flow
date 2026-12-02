package com.noleme.flow.internal;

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
     * The waiting step runs once per item of a stream, and the required step runs once, in a scope enclosing that
     * stream: every item waits for that one slot.
     *
     * @param step the required step
     */
    record Enclosing(NodeId step) implements Requirement {}

    /**
     * The required step runs once per item of a stream that doesn't enclose the waiting step: the waiting step waits for
     * that whole stream to close, as its compiled order already does. A stream's closing never blocks anything, so an
     * accumulator, which takes its stream's items as its input, is never blocked.
     *
     * @param step the required step
     * @param generator the generator of the stream it runs in
     */
    record StreamClosed(NodeId step, NodeId generator) implements Requirement {}
}
