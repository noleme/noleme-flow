package com.noleme.flow.slice;

import com.noleme.flow.FlowOut;
import com.noleme.flow.Sink;

/**
 * @author Pierre Lecerf (pierre.lecerf@illuin.tech)
 */
public class TestSink extends Slice<FlowOut<String>, Sink<String>>
{
    @Override
    protected Sink<String> define(FlowOut<String> upstream)
    {
        return upstream
            .pipe(v -> v + "_nop")
            .sink(v -> {})
        ;
    }
}
