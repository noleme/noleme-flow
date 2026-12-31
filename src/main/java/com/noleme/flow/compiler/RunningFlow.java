package com.noleme.flow.compiler;

import com.noleme.flow.Endable;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.io.output.Output;

import java.time.Duration;

/**
 * A run that was {@linkplain FlowRuntime#start started}, and goes on by itself. Any thread can use it.
 */
@Experimental
public interface RunningFlow
{
    /**
     * Has the run finish what it took, and take nothing more. Returns at once.
     * <ul>
     *     <li>What runs and is {@link Endable} is told: generators, and what steps opened. The rest goes on to its own end.</li>
     *     <li>What generators gave goes through all of its steps, and accumulations run with it.</li>
     *     <li>A part of the flow of which nothing has started, and that has nothing to do with the others, is left out: the
     *     output has nothing of it.</li>
     * </ul>
     * The run then succeeds. A generator that is waiting for its next item is waited for.
     */
    void end();

    /**
     * Same as {@link #end()}, then waits for the run to be over. It's {@linkplain #interrupt() interrupted} if that takes longer
     * than {@code atMost}, or if the calling thread is, whose interrupt flag is then set again. Steps still have to return, and
     * what is open to be closed.
     *
     * @return whether it ended by itself. Either way, nothing of it runs any more
     * @throws IllegalStateException if a step of this run calls it, as it would wait for itself. It can call {@link #end()}
     */
    boolean end(Duration atMost);

    /**
     * Stops the run where it is: the steps that are running are interrupted, no other starts, and the run fails. What wasn't done
     * is left for another run. Returns at once.
     */
    void interrupt();

    /**
     * Waits for the run to be over.
     *
     * @throws RunException as {@link FlowRuntime#run} does
     * @throws InterruptedException if the calling thread is interrupted. The run goes on
     * @throws IllegalStateException if a step of this run calls it, as it would wait for itself
     */
    Output output() throws RunException, InterruptedException;
}
