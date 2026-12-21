package com.noleme.flow;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.BiNode;
import com.noleme.flow.node.Node;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;

import java.util.Optional;

/**
 * Joins are a point of passage joining two upstream branchs of a DAG.
 * They accept two inputs from upstream, produce a joined output using a provided {@link BiTransformer} implementation, then pass it downstream.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/01
 */
public final class Join<I1, I2, O> extends BiNode implements FlowOut<O>
{
    private final BiTransformer<I1, I2, O> actor;
    private final Optional<Window.Lookup> lookup;

    /**
     *
     * @param input1
     * @param input2
     * @param actor
     */
    public Join(FlowOut<I1> input1, FlowOut<I2> input2, BiTransformer<I1, I2, O> actor)
    {
        super(input1, input2);
        this.actor = actor;
        this.lookup = Optional.empty();
    }

    /**
     * Joins with what is read of another stream: {@code I2} is then an {@code Optional} of that stream's values, or a
     * {@code List} of them.
     */
    Join(FlowOut<I1> input, Window.Lookup lookup, BiTransformer<I1, I2, O> actor)
    {
        super(input, lookup);
        this.actor = actor;
        this.lookup = Optional.of(lookup);
    }

    /**
     *
     * @return
     */
    public BiTransformer<I1, I2, O> getActor()
    {
        return this.actor;
    }

    /**
     * @return what the second input is, if it's read of another stream
     */
    public Optional<Window.Lookup> getLookup()
    {
        return this.lookup;
    }

    @Override
    public <N> Pipe<O, N> pipe(Transformer<O, N> transformer)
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
    public <JI, JO> Join<O, JI, JO> join(FlowOut<JI> input, BiTransformer<O, JI, JO> transformer)
    {
        return new Join<>(this, input, transformer);
    }

    @Override
    public <N> StreamGenerator<O, N> stream(Transformer<O, Generator<N>> generatorSupplier)
    {
        var pipe = new StreamGenerator<>(generatorSupplier);
        this.bind(pipe);
        return pipe;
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
        return waitingFor(this.pipe(new Marker.Waiting<>()), others);
    }

    /**
     *
     * @param loader
     * @return
     */
    public Join<I1, I2, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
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
     * @param name
     * @return
     */
    public Join<I1, I2, O> sample(String name)
    {
        this.collect(name);
        return this;
    }

    /**
     *
     * @param name
     * @return
     */
    public Join<I1, I2, O> name(String name)
    {
        this.name = name;
        return this;
    }
}
