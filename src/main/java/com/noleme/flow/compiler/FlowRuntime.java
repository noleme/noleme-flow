package com.noleme.flow.compiler;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public interface FlowRuntime
{
    /**
     *
     * @param input
     * @throws RunException
     */
    Output run(Input input) throws RunException;

    /**
     *
     * @throws RunException
     */
    default Output run() throws RunException
    {
        return this.run(Input.empty());
    }

    /**
     * Runs the flow in the background, on its own thread, and returns immediately. The JVM doesn't exit by itself until the run
     * is over.
     *
     * @param input the Input container, which holds the values that are only known when running the flow
     * @return the resulting RunningFlow, which can be used for ending the run, or for waiting for its output
     */
    @Experimental
    RunningFlow start(Input input);

    @Experimental
    default RunningFlow start()
    {
        return this.start(Input.empty());
    }
}
