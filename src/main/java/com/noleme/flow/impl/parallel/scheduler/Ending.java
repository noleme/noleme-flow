package com.noleme.flow.impl.parallel.scheduler;

/**
 * How a slot ended. Every slot the parallel scheduler creates ends exactly once.
 */
public enum Ending
{
    /** Its actor ran and returned. */
    COMPLETED,
    /** Its actor ran and asked to interrupt: the slots that take its value are blocked. */
    INTERRUPTED,
    /** It never ran, because one of its inputs was interrupted or blocked, or because it belongs to an error branch that isn't used. */
    BLOCKED,
    /** It never ran, because it waited for what another stream doesn't bring in this run, or takes a value that did. */
    ABANDONED,
    ;

    /**
     * @return whether the slot never ran
     */
    boolean isLost()
    {
        return this == BLOCKED || this == ABANDONED;
    }
}
