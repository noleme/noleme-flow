package com.noleme.flow.internal.model;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.actor.transformer.BiTransformer;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * What becomes of the failures of a step, if they don't all fail the run.
 *
 * @param branches those that take some of them: the first that matches does
 * @param letters what is told of the ones that no branch takes. Without it, they fail the run
 * @param others the steps whose values the conditions look at, once each. The step waits for them, and isn't blocked by them
 * @param values what the others gave, which is only known once the step runs: one that was skipped has none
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
     * @return whether the step only waits for the other one in case it fails: it runs without its value, unless it's also given it
     */
    public boolean isOnlyFor(NodeId other, Step step)
    {
        return this.others.contains(other) && !step.inputs().contains(other);
    }

    /**
     * To call before {@link #branchOf}, if there are others.
     */
    public OnError given(Map<NodeId, Object> values)
    {
        return new OnError(this.branches, this.letters, this.others, values);
    }

    /**
     * @return the start of the branch that takes a failure, if one does
     * @throws Exception if a condition fails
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
     * @param start the {@link Step.Caught} that starts it
     * @param type the failures it takes
     * @param condition tells which ones of those, from what the step was given, or from the value of {@code other} if there is
     *                  one; all of them without it
     * @param other the step whose value the condition looks at: if it has none, the branch takes nothing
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
