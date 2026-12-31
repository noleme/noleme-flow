package com.noleme.flow.internal.model;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * How the failures of a step are handled, when they don't all fail the run.
 *
 * @param branches the error branches of the step: the first one that matches handles the failure
 * @param letters the loader of {@code nonFatal(…)}, which receives the failures that no branch handles; if empty, these fail the run
 * @param others the steps whose values are used by the conditions, without duplicates. The step waits for them, but still runs if
 *               they are skipped
 * @param values the values of these other steps, which are only known once the step runs. A step that was skipped has none
 */
public record OnError(List<Branch> branches, Optional<Loader<DeadLetter<Object>>> letters, List<NodeId> others, Map<NodeId, Object> values)
{
    public OnError
    {
        branches = List.copyOf(branches);
        others = List.copyOf(others);
    }

    public OnError(List<Branch> branches, Optional<Loader<DeadLetter<Object>>> letters)
    {
        this(branches, letters, branches.stream().flatMap(branch -> branch.other().stream()).distinct().toList(), Map.of());
    }

    /**
     * @return whether the step only uses the value of the other one in its conditions, in which case it can run without it. This
     *         isn't the case if this value is also one of its inputs
     */
    public boolean isOnlyFor(NodeId other, Step step)
    {
        return this.others.contains(other) && !step.inputs().contains(other);
    }

    /**
     * Provides the values of the other steps. If there are other steps, this has to be called before {@link #branchOf}.
     */
    public OnError given(Map<NodeId, Object> values)
    {
        return new OnError(this.branches, this.letters, this.others, values);
    }

    /**
     * @return the first step of the branch that handles the failure, empty if there is none
     * @throws Exception if a condition throws one
     */
    public Optional<NodeId> branchOf(DeadLetter<Object> letter) throws Exception
    {
        for (Branch branch : this.branches)
        {
            if (branch.takes(letter, this.values))
                return Optional.of(branch.start());
        }
        return Optional.empty();
    }

    /**
     * @param start the {@link Step.Caught} at the start of the branch
     * @param type the type of the exceptions that the branch handles
     * @param condition checks whether the branch handles an exception of this type, based on the value of {@code other} if there
     *                  is one, or on the value the step was given otherwise; if empty, the branch handles all of them
     * @param other the step whose value is given to the condition; if this step was skipped, the branch is ignored
     */
    public record Branch(NodeId start, Class<? extends Exception> type, Optional<BiTransformer<Object, Exception, Boolean>> condition, Optional<NodeId> other)
    {
        private boolean takes(DeadLetter<Object> letter, Map<NodeId, Object> values) throws Exception
        {
            if (!this.type.isInstance(letter.cause()) || this.other.isPresent() && !values.containsKey(this.other.get()))
                return false;

            Object value = this.other.isPresent() ? values.get(this.other.get()) : letter.value();
            return this.condition.isEmpty() || this.condition.get().transform(value, letter.cause());
        }
    }
}
