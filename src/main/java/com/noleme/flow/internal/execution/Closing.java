package com.noleme.flow.internal.execution;

import java.util.ArrayList;
import java.util.List;

/**
 * Something to close: a generator, or what a step opened.
 *
 * @param slot what a failure to close is reported against
 */
public record Closing(Slot slot, AutoCloseable resource)
{
    /**
     * Closes the resource on the calling thread. The thread's interrupt flag is set aside meanwhile: some clients refuse to
     * close when it's set.
     *
     * @throws StepFailure if closing fails
     */
    public void run() throws StepFailure
    {
        boolean interrupted = Thread.interrupted();
        try {
            this.resource.close();
        }
        catch (Exception e) {
            throw new StepFailure(this.slot, e);
        }
        finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    /**
     * Closes each in turn, whatever the others throw.
     *
     * @throws StepFailure if closing one fails; the failures after the first are suppressed
     */
    public static void runAll(List<Closing> closings) throws StepFailure
    {
        List<Throwable> failures = new ArrayList<>();
        for (Closing closing : closings)
        {
            try {
                closing.run();
            }
            catch (StepFailure | Error e) {
                failures.add(e);
            }
        }
        if (failures.isEmpty())
            return;

        var first = failures.removeFirst();
        failures.forEach(first::addSuppressed);
        if (first instanceof Error error)
            throw error;
        throw (StepFailure) first;
    }
}
