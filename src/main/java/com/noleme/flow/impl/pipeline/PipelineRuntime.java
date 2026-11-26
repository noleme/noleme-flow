package com.noleme.flow.impl.pipeline;

import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.internal.CompiledFlow;
import com.noleme.flow.internal.SerialLoop;
import com.noleme.flow.internal.StepFailure;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.io.output.OutputMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Runs a compiled flow on the calling thread, one step at a time and one stream item at a time.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class PipelineRuntime implements FlowRuntime
{
    private final SerialLoop loop;

    private static final Logger logger = LoggerFactory.getLogger(PipelineRuntime.class);

    PipelineRuntime(CompiledFlow flow)
    {
        this.loop = new SerialLoop(flow);
    }

    @Override
    public Output run(Input input) throws RunException
    {
        var output = new OutputMap();
        output.setStartTime(Instant.now());

        try {
            this.loop.run(input, output);
            return output;
        }
        catch (StepFailure e) {
            logger.error("Flow node {} has thrown an error: {}", e.slot().step(), e.getCause().getMessage());
            throw new PipelineRunException(e.getMessage(), e.getCause(), new FailedRunHeap(output));
        }
        finally {
            output.setEndTime(Instant.now());
            logger.info("Ran pipeline in {}", output.elapsedTimeString());
        }
    }
}
