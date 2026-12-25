package com.noleme.flow.internal.heap;

import com.noleme.flow.internal.execution.StepFailure;

/**
 * A run's store, or a codec, failed, which fails the run. The exception they threw is the cause.
 */
public final class StorageFailure extends RuntimeException
{
    private StorageFailure(String message, Exception cause)
    {
        super(message, cause);
    }

    /**
     * @param action what failed, such as "Storing the value of node x"
     */
    static StorageFailure of(String action, Exception cause)
    {
        if (cause instanceof InterruptedException)
            Thread.currentThread().interrupt();
        return new StorageFailure(action + " has failed (" + cause.getClass().getName() + "): " + StepFailure.messageOf(cause), cause);
    }
}
