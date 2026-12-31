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
     * Same as {@link #run(Input)}, on a thread of its own: returns at once, with what ends the run or waits for it. The JVM
     * doesn't exit before it's over.
     */
    @Experimental
    RunningFlow start(Input input);

    @Experimental
    default RunningFlow start()
    {
        return this.start(Input.empty());
    }
}
