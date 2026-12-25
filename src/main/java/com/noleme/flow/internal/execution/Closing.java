package com.noleme.flow.internal.execution;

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
        for (int i = 0; i < closings.size(); i++)
        {
            try {
                closings.get(i).run();
            }
            catch (StepFailure | Error e) {
                runAllAfter(e, closings.subList(i + 1, closings.size()));
                throw e;
            }
        }
    }

    /**
     * As {@link #runAll}, after something else failed: what closing throws is suppressed by that failure.
     */
    public static void runAllAfter(Throwable failure, List<Closing> closings)
    {
        for (Closing closing : closings)
        {
            try {
                closing.run();
            }
            catch (StepFailure | Error e) {
                /* The JVM always throws the same OutOfMemoryError in the end, and nothing can be suppressed by itself */
                if (e != failure)
                    failure.addSuppressed(e);
            }
        }
    }
}
