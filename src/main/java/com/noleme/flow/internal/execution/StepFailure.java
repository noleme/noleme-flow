package com.noleme.flow.internal.execution;

/**
 * A step's actor failed, which fails the run. The actor's exception is the cause.
 */
public final class StepFailure extends Exception
{
    private final Slot slot;

    public StepFailure(Slot slot, Exception cause)
    {
        super(message(slot, cause), cause);
        this.slot = slot;
        /* Its flag was cleared as this was thrown, and nobody would know that the thread was asked to stop */
        if (cause instanceof InterruptedException)
            Thread.currentThread().interrupt();
    }

    /**
     * @return how a run reports the failure of a slot's actor
     */
    public static String message(Slot slot, Throwable cause)
    {
        return "Node " + slot.step() + " has thrown an exception (" + cause.getClass().getName() + "): " + messageOf(cause);
    }

    /**
     * @return its message, unless it fails to give it: the run still has to end, and to tell what failed
     */
    public static String messageOf(Throwable cause)
    {
        try {
            return cause.getMessage();
        }
        catch (Throwable _) {
            return "its message can't be read";
        }
    }

    public Slot slot()
    {
        return this.slot;
    }
}
