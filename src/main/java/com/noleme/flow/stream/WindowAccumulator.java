package com.noleme.flow.stream;

import com.noleme.flow.FlowIn;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Window;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;

import java.time.Instant;
import java.util.Collection;
import java.util.Objects;

/**
 * Accumulates a stream window by window, and starts a stream of its own: one item per window that has items, in order.
 */
@Experimental
public final class WindowAccumulator<I, O> extends SimpleNode<BiTransformer<Instant, Collection<I>, O>> implements FlowIn<I>, FlowOut<O>
{
    private final Window.Tumbling window;

    /**
     * @param input the node whose items are accumulated
     * @param window how the items are split
     * @param actor makes an item of the resulting stream from a window's start and its items
     */
    public WindowAccumulator(FlowOut<I> input, Window.Tumbling window, BiTransformer<Instant, Collection<I>, O> actor)
    {
        super(input, actor);
        this.window = Objects.requireNonNull(window, "window cannot be null");
    }

    public Window.Tumbling getWindow()
    {
        return this.window;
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
    public <NO> StreamGenerator<O, NO> stream(Transformer<O, Generator<NO>> generatorSupplier)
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
        return waitingFor(this.pipe(new Marker.Waiting<>()), others);
    }

    @Override
    public Recipient<O> collect(String name)
    {
        var recipient = new Recipient<O>(name);
        this.bind(recipient);
        return recipient;
    }

    @Override
    public WindowAccumulator<I, O> driftSink(Loader<O> loader)
    {
        this.sink(loader);
        return this;
    }

    @Override
    public WindowAccumulator<I, O> name(String name)
    {
        this.name = name;
        return this;
    }
}
