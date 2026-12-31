package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.stream.StreamJoin;
import com.noleme.flow.stream.WindowAccumulator;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * A node whose failures can go to a branch of their own, instead of failing the run.
 * <p>
 * Each {@code onError(…)} adds a branch, for some failures or for all. They are tried in the order they are said, and the
 * first one that matches takes the failure. If none does, {@code nonFatal(…)} does, if the node has it: otherwise, the run
 * fails.
 * <p>
 * Each has a {@code failures(…)} that adds the same branch, and gives its first node instead. That's for going on from several
 * branches at once, or for coming back from one:
 * {@code price.or(price.failures().pipe(letter -> catalogue.find(letter.value())))}.
 * <p>
 * The branch starts from what the step was given, and why it failed. It runs where the step does: once per item, in a stream,
 * and the item isn't over before its branch is. What depends on the step is skipped, as for an interruption:
 * {@link FlowOut#orElse orElse} and {@link FlowOut#or or} go on.
 * <p>
 * Nothing in a branch that isn't taken runs, what would go on after a skip included. What joins or waits for something of a branch
 * is in it too. A failure in the branch is a failure as any other.
 * <p>
 * To say right after the step, and after {@code with(…)}: a branch is taken once the wrappers have given up. A step that
 * interrupts isn't a failure, neither is one that ends because the run is being stopped.
 *
 * @param <I> what the step is given: {@link DeadLetter#value()} tells what that is for each kind
 * @param <N> the type of the node
 */
@Experimental
public sealed interface Fallible<I, N extends Fallible<I, N>> extends Node permits Source, Pipe, Join, Sink, StreamJoin, WindowAccumulator
{
    /**
     * Sends every failure that no branch before this one takes to a branch.
     *
     * @param branch binds the nodes of the branch to its start. Called once, at once
     * @return this node
     */
    default N onError(Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(), branch);
    }

    /**
     * Sends the failures of a type to a branch, those of its subclasses included. An exception that another one wraps isn't
     * looked for.
     *
     * @return this node
     */
    default N onError(Class<? extends Exception> type, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(type), branch);
    }

    /**
     * Sends the failures that match to a branch.
     *
     * @param condition tells whether the branch takes a failure, on the thread of the step. If it fails, so does the run
     * @return this node
     */
    default N onError(Transformer<Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(condition), branch);
    }

    /**
     * Does the same, from what the step was given too.
     *
     * @param condition is given what the step was, then why it failed
     * @return this node
     */
    default N onError(BiTransformer<I, Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(condition), branch);
    }

    /**
     * Sends the failures to a branch if the value of another node matches: to a backup that is up, for instance.
     * <p>
     * As for a join, that node runs in the same item, in an item that contains it, or once per run. The step waits for it, even if
     * it then doesn't fail. If that node was skipped, it has no value: the step still runs, and the branch takes nothing.
     *
     * @param other the node whose value the condition looks at
     * @param condition tells whether the branch takes the failure, on the thread of the step. If it fails, so does the run
     * @return this node
     */
    default <C> N onError(FlowOut<C> other, Transformer<C, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.bind(this.failures(other, condition), branch);
    }

    /**
     * Adds the same branch as {@link #onError(Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures()
    {
        return this.failures(Exception.class);
    }

    /**
     * Adds the same branch as {@link #onError(Class, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(Class<? extends Exception> type)
    {
        return AbstractNode.base(this).branch(new Marker.Caught<>(type, Optional.empty(), Optional.empty()));
    }

    /**
     * Adds the same branch as {@link #onError(Transformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(Transformer<Exception, Boolean> condition)
    {
        Objects.requireNonNull(condition, "condition cannot be null");
        return this.failures((_, cause) -> condition.transform(cause));
    }

    /**
     * Adds the same branch as {@link #onError(BiTransformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures(BiTransformer<I, Exception, Boolean> condition)
    {
        return AbstractNode.base(this).branch(new Marker.Caught<>(Exception.class, Optional.of(condition), Optional.empty()));
    }

    /**
     * Adds the same branch as {@link #onError(FlowOut, Transformer, Consumer)}.
     *
     * @return the first node of the branch
     */
    default <C> FlowOut<DeadLetter<I>> failures(FlowOut<C> other, Transformer<C, Boolean> condition)
    {
        Objects.requireNonNull(other, "other cannot be null");
        Objects.requireNonNull(condition, "condition cannot be null");
        BiTransformer<C, Exception, Boolean> matches = (value, _) -> condition.transform(value);
        return AbstractNode.base(this).branch(new Marker.Caught<>(Exception.class, Optional.of(matches), Optional.of(other)));
    }

    /**
     * Has the failures that no branch takes skip what depends on this step, instead of failing the run.
     *
     * @return this node
     */
    N nonFatal();

    /**
     * Does the same, and tells of each failure.
     *
     * @return this node
     */
    N nonFatal(Loader<DeadLetter<I>> letters);

    @SuppressWarnings("unchecked")
    private N bind(FlowOut<DeadLetter<I>> start, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        Objects.requireNonNull(branch, "branch cannot be null");
        branch.accept(start);
        return (N) this;
    }
}
