package com.noleme.flow.impl.parallel;

import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.pipeline.runtime.heap.Heap;

/**
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/02
 */
public class ParallelRunException extends RunException
{
    private final Heap heap;

    public ParallelRunException(String message, Heap heap)
    {
        super(message);
        this.heap = heap;
    }

    public ParallelRunException(String message, Throwable cause, Heap heap)
    {
        super(message, cause);
        this.heap = heap;
    }

    /**
     * @return a view of the failed run that only provides its {@link Heap#getOutput() output}
     * @deprecated the heap is internal to a run; only its output outlives it
     */
    @Deprecated(since = "0.19.0")
    public Heap getHeap()
    {
        return heap;
    }
}
