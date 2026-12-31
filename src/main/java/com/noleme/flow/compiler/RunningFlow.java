package com.noleme.flow.compiler;

import com.noleme.flow.Endable;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.io.output.Output;

import java.time.Duration;

/**
 * A run that was {@linkplain FlowRuntime#start started} in the background. Its methods can be called from any thread.
 */
@Experimental
public interface RunningFlow
{
    /**
     * Asks the run to finish what it has started, and returns immediately. The run then succeeds:
     * <ul>
     *     <li>Generators and opened resources are notified if they are {@link Endable}, so that they can end early. The other
     *     generators keep going until their last item.</li>
     *     <li>Items that were already read go through all of their remaining steps, and accumulators run as usual.</li>
     *     <li>If the flow has several parts that aren't connected to each other, those that haven't started yet are skipped, and
     *     the values they would have collected are absent from the output.</li>
     * </ul>
     * The run can't end while a generator is waiting for its next item.
     */
    void end();

    /**
     * Same as {@link #end()}, but waits for the run to be over. The run is {@linkplain #interrupt() interrupted} if it takes
     * longer than {@code atMost}, or if the calling thread is interrupted while waiting, in which case the interrupt flag of
     * this thread is set again.
     * <p>
     * This method can take longer than {@code atMost}, as steps still have to return once they are interrupted, and open
     * resources have to be closed. Once it returns, nothing is running in the background anymore.
     *
     * @param atMost how long the run can take before it's interrupted
     * @return true if the run ended by itself, false if it had to be interrupted
     * @throws IllegalStateException if it's called by a step of this run, which would be waiting for itself; such a step can call
     *                               {@link #end()} instead
     */
    boolean end(Duration atMost);

    /**
     * Interrupts the run, and returns immediately. The steps that are running are interrupted, no other step starts, and the run
     * fails. Items that aren't done are left for another run.
     */
    void interrupt();

    /**
     * Waits for the run to be over, and returns its output.
     *
     * @return the output of the run
     * @throws RunException if the run failed, like {@link FlowRuntime#run} would
     * @throws InterruptedException if the calling thread is interrupted while waiting, which doesn't affect the run
     * @throws IllegalStateException if it's called by a step of this run, which would be waiting for itself
     */
    Output output() throws RunException, InterruptedException;
}
