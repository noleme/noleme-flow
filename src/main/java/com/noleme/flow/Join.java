package com.noleme.flow;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.BiNode;
import com.noleme.flow.stream.StreamAccumulator;
import com.noleme.flow.stream.StreamGenerator;

import java.util.Optional;
import java.util.function.Function;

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
    private final boolean latest;
    private final Optional<Window.Keyed<?, ?>> window;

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
        this.latest = false;
        this.window = Optional.empty();
    }

    /**
     * Joins with the latest value of another stream: {@code I2} is then an {@code Optional} of that stream's values.
     */
    Join(FlowOut<I1> input, Latest<?> latest, BiTransformer<I1, I2, O> actor)
    {
        super(input, latest);
        this.actor = actor;
        this.latest = true;
        this.window = Optional.empty();
    }

    /**
     * Joins with the latest value of a window: {@code I2} is then an {@code Optional} of the other stream's values.
     */
    Join(FlowOut<I1> input, Window.Keyed<I1, ?> window, BiTransformer<I1, I2, O> actor)
    {
        super(input, new Latest<>(window.window().other()));
        this.actor = actor;
        this.latest = true;
        this.window = Optional.of(window);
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
     * @return whether the second input is the latest value of another stream, which the join doesn't wait for
     */
    public boolean joinsLatest()
    {
        return this.latest;
    }

    /**
     * @return the window the latest value is read from, if it is read from one
     */
    public Optional<Window.Keyed<?, ?>> getWindow()
    {
        return this.window;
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
    public <N> StreamGenerator<O, N> stream(Function<O, Generator<N>> generatorSupplier)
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
        return waitingFor(this.pipe(value -> value), others);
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
