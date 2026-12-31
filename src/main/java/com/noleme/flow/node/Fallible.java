package com.noleme.flow.node;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.FlowOut;
import com.noleme.flow.Join;
import com.noleme.flow.Pipe;
import com.noleme.flow.Sink;
import com.noleme.flow.Source;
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
        return this.onError(Exception.class, branch);
    }

    /**
     * Sends the failures of a type to a branch, those of its subclasses included. An exception that another one wraps isn't
     * looked for.
     *
     * @return this node
     */
    default N onError(Class<? extends Exception> type, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.branch(new Marker.Caught<>(type, Optional.empty(), Optional.empty()), branch);
    }

    /**
     * Sends the failures that match to a branch.
     *
     * @param condition tells whether the branch takes a failure, on the thread of the step. If it fails, so does the run
     * @return this node
     */
    default N onError(Transformer<Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        Objects.requireNonNull(condition, "condition cannot be null");
        return this.onError((_, cause) -> condition.transform(cause), branch);
    }

    /**
     * Does the same, from what the step was given too.
     *
     * @param condition is given what the step was, then why it failed
     * @return this node
     */
    default N onError(BiTransformer<I, Exception, Boolean> condition, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        return this.branch(new Marker.Caught<>(Exception.class, Optional.of(condition), Optional.empty()), branch);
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
        Objects.requireNonNull(other, "other cannot be null");
        Objects.requireNonNull(condition, "condition cannot be null");
        BiTransformer<C, Exception, Boolean> matches = (value, _) -> condition.transform(value);
        return this.branch(new Marker.Caught<>(Exception.class, Optional.of(matches), Optional.of(other)), branch);
    }

    /**
     * Sends every failure that no branch before this one takes to a branch, as {@link #onError(Consumer)} does, and gives its
     * start. That's for going on from several branches at once, or for coming back from one:
     * {@code price.or(price.failures().pipe(letter -> catalogue.find(letter.value())))}.
     *
     * @return the first node of the branch
     */
    default FlowOut<DeadLetter<I>> failures()
    {
        return AbstractNode.base(this).branch(new Marker.Caught<>(Exception.class, Optional.empty(), Optional.empty()));
    }

    @SuppressWarnings("unchecked")
    private N branch(Marker.Caught<I> caught, Consumer<? super FlowOut<DeadLetter<I>>> branch)
    {
        Objects.requireNonNull(branch, "branch cannot be null");
        branch.accept(AbstractNode.base(this).branch(caught));
        return (N) this;
    }
}
