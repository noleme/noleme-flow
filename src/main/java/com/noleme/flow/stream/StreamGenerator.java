package com.noleme.flow.stream;

import com.noleme.flow.FlowIn;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.io.output.Recipient;
import com.noleme.flow.node.Node;
import com.noleme.flow.node.SimpleNode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Starts a stream: its supplier runs once per value of the node upstream, and the generator it creates yields this
 * node's values, one level deeper. Its {@code maxParallelism} applies to each instance of the stream, that is per value
 * upstream; the global {@code Concurrency} caps how many steps run at once overall.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/12/03
 */
public final class StreamGenerator<I, O> extends SimpleNode<Transformer<I, Generator<O>>> implements FlowIn<I>, FlowOut<O>
{
    private int maxParallelism = 1;
    private final List<Node> signals = new ArrayList<>();

    /**
     * @param generatorSupplier
     */
    public StreamGenerator(Transformer<I, Generator<O>> generatorSupplier)
    {
        super(generatorSupplier);
    }

    /**
     *
     * @param input
     * @return
     */
    public Generator<O> produceGenerator(I input) throws Exception
    {
        return this.getActor().transform(input);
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
    public <N> StreamGenerator<O, N> stream(Transformer<O, Generator<N>> generatorSupplier)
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
     * Ends this stream once {@code signal} produces a value that matches: the generator isn't called again, the items
     * already generated finish, and the accumulators run on those. If the generator is being called as the signal comes,
     * that call finishes too, along with the item it may return. Called several times, the first match ends it.
     * <p>
     * What waits for another stream, in this one or in one made from it, doesn't keep that stream going, even if this
     * generator has ended: it's dropped, unless that stream goes on for itself and brings what is missing.
     * <p>
     * A stream that only serves others, as a signal or for its last value, ends with the last stream it serves. One with a
     * sink or an accumulation goes on to its own end, whoever waits for that sink: if it's endless, it needs its own
     * {@code until}. Both streams must be started once per run: otherwise the compilation fails with a
     * {@code CompilationException}.
     *
     * @param signal a node of another stream, or of this one
     * @param condition tells whether a value of the signal ends this stream; it may throw, as any actor
     * @return this node
     */
    @Experimental
    public <S> StreamGenerator<I, O> until(FlowOut<S> signal, Transformer<S, Boolean> condition)
    {
        Objects.requireNonNull(signal, "signal cannot be null");
        Objects.requireNonNull(condition, "condition cannot be null");

        var match = signal.interruptIf(value -> !condition.transform(value));
        this.signals.add(match);
        this.relate(match);
        return this;
    }

    /**
     * @return the nodes that end this stream as soon as one of them completes, read-only
     */
    public List<Node> getSignals()
    {
        return Collections.unmodifiableList(this.signals);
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
