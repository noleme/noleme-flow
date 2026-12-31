package com.noleme.flow.internal.execution;

/**
 * A step's actor failed, which fails the run. The actor's exception is the cause.
 */
public final class StepFailure extends Exception
{
    private final Slot slot;

    public StepFailure(Slot slot, Exception cause)
    {
        this(slot, message(slot, cause), cause);
    }

    private StepFailure(Slot slot, String message, Exception cause)
    {
        super(message, cause);
        this.slot = slot;
        /* Its flag was cleared as this was thrown, and nobody would know that the thread was asked to stop */
        if (cause instanceof InterruptedException)
            Thread.currentThread().interrupt();
    }

    /**
     * @param slot the slot that was about to run, which hasn't thrown anything
     */
    public static StepFailure interrupted(Slot slot)
    {
        return new StepFailure(slot, "The run was interrupted", new InterruptedException("interrupted before " + slot.step()));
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
