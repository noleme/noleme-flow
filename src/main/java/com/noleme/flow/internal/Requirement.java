package com.noleme.flow.internal;

/**
 * Something a step waits for before it runs: a required step, classified by where that step runs relative to the
 * step that waits. A generator waits in the scope its stream runs within, since its requirements are met before its
 * stream starts.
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
     * @param data whether the waiting step takes the required step's value as an input, rather than only running
     *             after it
     */
    record SameScope(NodeId step, boolean data) implements Requirement {}

    /**
     * The waiting step runs once per item of a stream, and the required step runs once, in a scope enclosing that
     * stream: every item waits for that one slot.
     *
     * @param step the required step
     * @param data whether the waiting step takes the required step's value as an input
     */
    record Enclosing(NodeId step, boolean data) implements Requirement {}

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
