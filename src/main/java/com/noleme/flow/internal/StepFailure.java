package com.noleme.flow.internal;

/**
 * A step's actor failed, which fails the run. The actor's exception is the cause.
 */
public final class StepFailure extends Exception
{
    private final Slot slot;

    public StepFailure(Slot slot, Exception cause)
    {
        super("Node " + slot.step() + " has thrown an exception (" + cause.getClass().getName() + "): " + cause.getMessage(), cause);
        this.slot = slot;
    }

    public Slot slot()
    {
        return this.slot;
    }
}
