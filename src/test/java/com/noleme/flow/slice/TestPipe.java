package com.noleme.flow.slice;

import com.noleme.flow.FlowOut;

/**
 * @author Pierre Lecerf (pierre.lecerf@illuin.tech)
 */
public class TestPipe extends Slice<FlowOut<String>, FlowOut<String>>
{
    @Override
    protected FlowOut<String> define(FlowOut<String> upstream)
    {
        return upstream
            .pipe(v -> v + "_ghi")
            .pipe(v -> v + "_klm")
        ;
    }
}
