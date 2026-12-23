package com.noleme.flow;

import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.impl.parallel.ParallelCompiler;
import com.noleme.flow.impl.parallel.ParallelRuntime;
import com.noleme.flow.impl.pipeline.PipelineCompiler;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.input.InputExtractor;
import com.noleme.flow.io.input.Key;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import com.noleme.flow.stream.StreamGenerator;

import java.util.*;

/**
 * A helper class for initiating flows, it also provides a handful of shorthand methods for building and launching flow DAGs.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/02/28
 */
public final class Flow
{
    private Flow() {}

    /**
     * Compiles the DAG connected to the given nodes into a runtime that runs on the calling thread, one step at a time
     * and one stream item at a time.
     *
     * @param nodes one or several nodes from the DAG
     * @return a runtime to run the flow with, as many times as needed
     * @throws CompilationException if the DAG can't be compiled
     */
    public static FlowRuntime createPipeline(Node... nodes)
    {
        return createPipeline(new PipelineOptions(), nodes);
    }

    /**
     * Compiles the DAG connected to the given nodes into a runtime that runs on the calling thread, one step at a time
     * and one stream item at a time.
     *
     * @param options the runtime's settings
     * @param nodes one or several nodes from the DAG
     * @return a runtime to run the flow with, as many times as needed
     * @throws CompilationException if the DAG can't be compiled
     */
    public static FlowRuntime createPipeline(PipelineOptions options, Node... nodes)
    {
        return new PipelineCompiler(options).compile(nodes);
    }

    /**
     * Compiles the DAG connected to the given nodes into a runtime that runs independent steps at the same time, each
     * run on virtual threads of its own. The runtime accepts concurrent runs, each with its own state.
     *
     * @param concurrency how many steps run at once
     * @param nodes one or several nodes from the DAG
     * @return a runtime to run the flow with, as many times as needed
     * @throws CompilationException if the DAG can't be compiled
     * @see ParallelRuntime
     */
    public static FlowRuntime createParallel(Concurrency concurrency, Node... nodes)
    {
        return createParallel(ParallelOptions.of(concurrency), nodes);
    }

    /**
     * Compiles the DAG connected to the given nodes into a runtime that runs independent steps at the same time. The
     * runtime accepts concurrent runs, each with its own state.
     *
     * @param options the runtime's settings: how many steps run at once, and where
     * @param nodes one or several nodes from the DAG
     * @return a runtime to run the flow with, as many times as needed
     * @throws CompilationException if the DAG can't be compiled
     * @see ParallelRuntime
     */
    public static FlowRuntime createParallel(ParallelOptions options, Node... nodes)
    {
        return new ParallelCompiler(options).compile(nodes);
    }

    /**
     * Returns a {@link Source} node from a given {@link Extractor} instance.
     * The source node can be used to initiate a flow.
     *
     * @param extractor an Extractor instance from which to initiate a flow Source
     * @param <O> the type of the Source
     * @return the resulting Source node
     */
    public static <O> Source<O> from(Extractor<O> extractor)
    {
        return new Source<>(extractor);
    }

    /**
     * As {@link #from(Extractor)}, for an extractor that opens a resource. The runtime closes it as the run ends: see
     * {@link FlowOut#open}.
     *
     * @param extractor opens the resource, once per run; returning null fails the run
     * @param <R> the type of the resource
     * @return the resulting Source node
     */
    public static <R extends AutoCloseable> Source<R> open(Extractor<R> extractor)
    {
        return new Source<>(new Opening.From<>(extractor));
    }

    /**
     * Returns a {@link Source} node from a {@link Transformer} and a static input.
     * The transformer will be effectively used as an {@link Extractor}.
     * The source node can be used to initiate a flow.
     *
     * @param transformer a Transformer instance from which to initiate a flow Source
     * @param input a value that will be provided as input to the transformer
     * @param <I> the type of the Transformer input
     * @param <O> the type of the Source
     * @return the resulting Source node
     */
    public static <I, O> Source<O> from(Transformer<I, O> transformer, I input)
    {
        return new Source<>(transformer.asExtractor(input));
    }

    /**
     * Returns a {@link Source} node from a dynamic input referenced by its input key within the {@link Input} container.
     *
     * @param key the key of a value within the Input container
     * @param <O> the expected type of the value
     * @return the resulting Source node
     */
    public static <O> Source<O> from(Key<O> key)
    {
        return new Source<>(new InputExtractor<>(key));
    }

    /**
     * Returns a {@link Source} node from a dynamic input referenced by its input identifier within the {@link Input} container.
     *
     * @param inputIdentifier the identifier of a value within the Input container
     * @param <O> the expected type of the value
     * @return the resulting Source node
     */
    public static <O> Source<O> from(String inputIdentifier)
    {
        //noinspection unchecked
        return (Source<O>) new Source<>(new InputExtractor<>(Input.key(inputIdentifier)));
    }

    /**
     * Applies a slice that has no input, and returns what the slice returns: the node to go on from, or a record of
     * several.
     *
     * @param slice a slice with no input
     * @param <O> what the slice returns
     */
    @Experimental
    public static <O> O from(Slice<Void, O> slice)
    {
        return slice.apply(null);
    }

    /**
     * Returns a {@link StreamGenerator} node from a {@link Generator} provider function.
     * If the node is activated during a flow run, the supplier will be called once to initiate a {@link Generator}, and the generator will be responsible for providing stream inputs.
     *
     * @param generatorSupplier the Generator provider
     * @param <O> the type of downstream stream flow
     * @return the resulting StreamGenerator node
     */
    public static <O> StreamGenerator<Void, O> stream(Extractor<Generator<O>> generatorSupplier)
    {
        return new StreamGenerator<>(i -> generatorSupplier.extract());
    }

    /**
     * An adapter function for leveraging a given {@link Transformer} over a collection of its inputs.
     * It essentially produces a {@link Transformer} that will iterate over the input collection and delegate each item to the provided {@link Transformer} implementation.
     *
     * @param transformer A transformer instance to be wrapped
     * @param <C> the type of the upstream flow collection
     * @param <I> the type of the upstream flow collection items
     * @param <O> the type of the downstream flow
     * @return the resulting wrapper Transformer node
     */
    public static <I, O, C extends Collection<I>> Transformer<C, List<O>> aggregate(Transformer<I, O> transformer)
    {
        return collection -> {
            List<O> output = new ArrayList<>(collection.size());
            for (I input : collection)
                output.add(transformer.transform(input));
            return output;
        };
    }

    /**
     * An adapter function for leveraging a given {@link BiTransformer} over a collection of its inputs.
     * It essentially produces a {@link BiTransformer} that will iterate over the input collection and delegate each item to the provided {@link BiTransformer} implementation.
     *
     * @param transformer A bi-transformer instance to be wrapped
     * @param <C> the type of incoming flow collection A
     * @param <I1> the type of incoming flow collection items A
     * @param <I2> the type of incoming flow B
     * @param <O> the type of the downstream flow
     * @return the resulting wrapper BiTransformer node
     */
    public static <I1, I2, O, C extends Collection<I1>> BiTransformer<C, I2, List<O>> aggregate(BiTransformer<I1, I2, O> transformer)
    {
        return (collection, joined) -> {
            List<O> output = new ArrayList<>(collection.size());
            for (I1 input : collection)
                output.add(transformer.transform(input, joined));
            return output;
        };
    }

    /**
     * Returns a set of {@link Node} that are considered to be "source nodes" or "root nodes" to the provided node.
     * A "source node" is defined here as an entry-point into the node graph that has to be traversed in order to reach a given node.
     *
     * This can be useful if you want to chain pipeline sections for which you only have references to the lowest nodes (which should be common given the builder pattern used by the Pipe API).
     *
     * @param node a node from which to perform the Source lookup
     * @return a set containing any Source node that was found to be a upstream of the provided node
     */
    public static Set<Node> sources(Node node)
    {
        Set<Node> roots = new HashSet<>();
        Set<Node> visited = new HashSet<>();
        Queue<Node> queue = new ArrayDeque<>();

        queue.add(node);
        while (!queue.isEmpty())
        {
            Node n = queue.poll();
            visited.add(n);

            if (n.getUpstream().isEmpty())
                roots.add(n);

            for (Node usn : n.getUpstream())
            {
                if (!visited.contains(usn))
                    queue.add(usn);
            }
        }

        return roots;
    }
}
