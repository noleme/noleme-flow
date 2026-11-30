package com.noleme.flow.impl.pipeline;

import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.runtime.heap.Heap;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class PipelineRunException extends RunException
{
    private final Heap heap;

    public PipelineRunException(String message, Heap heap)
    {
        super(message);
        this.heap = heap;
    }

    public PipelineRunException(String message, Throwable cause, Heap heap)
    {
        super(message, cause);
        this.heap = heap;
    }

    /**
     * @deprecated the heap is internal to a run; only its output outlives it
     */
    @Deprecated(since = "0.19.0")
    public Heap getHeap()
    {
        return heap;
    }
}
