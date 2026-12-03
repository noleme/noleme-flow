package com.noleme.flow.stream;

import com.noleme.flow.FlowIn;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;

import java.util.function.Function;

/**
 * Starts a stream: its supplier runs once per value of the node upstream, and the generator it creates yields this
 * node's values, one level deeper. Its {@code maxParallelism} applies to each instance of the stream, that is per value
 * upstream; the global {@code Concurrency} caps how many steps run at once overall.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/03
 */
public final class StreamGenerator<I, O> extends SimpleNode<Function<I, Generator<O>>> implements FlowIn<I>, FlowOut<O>
{
    private int maxParallelism = 1;

    /**
     * @param generatorSupplier
     */
    public StreamGenerator(Function<I, Generator<O>> generatorSupplier)
    {
        super(generatorSupplier);
    }

    /**
     *
     * @param input
     * @return
     */
    public Generator<O> produceGenerator(I input)
    {
        return this.getActor().apply(input);
    }

    @Override
    public <NO> Pipe<O, NO> pipe(Transformer<O, NO> transformer)
    {
        var pipe = new Pipe<>(transformer);
        this.bind(pipe);
        return pipe;
    }

    @Override
    public Sink<O> sink(Loader<O> loader)
    {
        var sink = new Sink<>(loader);
        this.bind(sink);
        return sink;
    }

    @Override
    public <N> StreamGenerator<O, N> stream(Function<O, Generator<N>> generatorSupplier)
    {
        var generator = new StreamGenerator<>(generatorSupplier);
        this.bind(generator);
        return generator;
    }

    @Override
    public <N> StreamAccumulator<O, N> accumulate(Accumulator<O, N> accumulator)
    {
        var acc = new StreamAccumulator<>(accumulator);
        this.bind(acc);
        return acc;
    }

    @Override
    public Pipe<O, O> waitFor(Node... others)
    {
        return waitingFor(this.pipe(value -> value), others);
    }

    @Override
    public Recipient<O> collect(String name)
    {
        Recipient<O> recipient = new Recipient<>(name);
        this.bind(recipient);
        return recipient;
    }

    /**
     *
     * @param loader
     * @return
     */
    public StreamGenerator<I, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    public int getMaxParallelism()
    {
        return this.maxParallelism;
    }

    /**
     * Sets how many items of each instance of the stream may be in flight at once.
     */
    public StreamGenerator<I, O> setMaxParallelism(int factor)
    {
        if (factor < 1)
            throw new RuntimeException("StreamGenerator maximum parallelism factor is expected to be larger or equal to 1");

        this.maxParallelism = factor;
        return this;
    }

    /**
     *
     * @param name
     * @return
     */
    public StreamGenerator<I, O> name(String name)
    {
        this.name = name;
        return this;
    }
}
