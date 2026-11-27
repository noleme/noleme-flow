package com.noleme.flow.impl.pipeline;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.impl.pipeline.runtime.heap.Heap;
import com.noleme.flow.io.input.Key;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.stream.StreamGenerator;

import java.util.Collection;

/**
 * What {@link PipelineRunException#getHeap()} and {@code ParallelRunException.getHeap()} return for a failed run: its
 * {@link Output}, the only part of a heap a caller can still use once the run has ended.
 */
@SuppressWarnings("rawtypes")
public final class FailedRunHeap implements Heap
{
    private final Output output;

    public FailedRunHeap(Output output)
    {
        this.output = output;
    }

    @Override
    public Output getOutput()
    {
        return this.output;
    }

    @Override
    public Heap push(String id, Object returnValue, int counter)
    {
        throw unsupported();
    }

    @Override
    public boolean has(String id)
    {
        throw unsupported();
    }

    @Override
    public Object peek(String id)
    {
        throw unsupported();
    }

    @Override
    public Object consume(String id)
    {
        throw unsupported();
    }

    @Override
    public Generator getStreamGenerator(StreamGenerator node)
    {
        throw unsupported();
    }

    @Override
    public long getNextStreamOffset(StreamGenerator node)
    {
        throw unsupported();
    }

    @Override
    public Heap push(String id, long offset, Object returnValue, int counter)
    {
        throw unsupported();
    }

    @Override
    public boolean has(String id, long offset)
    {
        throw unsupported();
    }

    @Override
    public Object peek(String id, long offset)
    {
        throw unsupported();
    }

    @Override
    public Object consume(String id, long offset)
    {
        throw unsupported();
    }

    @Override
    public Collection<Object> consumeAll(String id)
    {
        throw unsupported();
    }

    @Override
    public boolean hasInput(Key<?> key)
    {
        throw unsupported();
    }

    @Override
    public <T> T getInput(Key<T> key)
    {
        throw unsupported();
    }

    @Override
    public Heap setOutput(String identifier, Object value)
    {
        throw unsupported();
    }

    private static UnsupportedOperationException unsupported()
    {
        return new UnsupportedOperationException("A failed run only exposes its output");
    }
}
