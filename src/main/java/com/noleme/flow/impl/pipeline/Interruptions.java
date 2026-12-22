package com.noleme.flow.impl.pipeline;

import com.noleme.flow.internal.model.Step;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Queue;

/**
 * Which steps of a run don't run, because of an interruption in their scope, or in one enclosing it.
 */
final class Interruptions
{
    private final Layout layout;
    /* By level, what was blocked: in the root scope, then in the current item of each level, cleared after that item */
    private final boolean[][] blocked;

    Interruptions(Layout layout)
    {
        this.layout = layout;
        this.blocked = new boolean[layout.depth][layout.steps.length];
    }

    /**
     * Blocks the steps that wait for one that interrupted, directly or not, apart from those that go on with what there is:
     * accumulators, and steps that take the first value of several.
     *
     * @param from the first index it may block, the rest of the run being out of its scope
     * @param to the index after the last one it may block
     */
    void block(int interrupted, int from, int to)
    {
        boolean[] blocked = this.blocked[this.layout.levels[interrupted] + (this.layout.steps[interrupted].startsStream() ? 1 : 0)];
        Queue<Integer> queue = new ArrayDeque<>();
        for (int waiting : this.layout.waiters[interrupted])
            queue.add(waiting);
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (this.layout.steps[index] instanceof Step.Accumulate || this.layout.steps[index] instanceof Step.FirstOf || index < from || index >= to || blocked[index])
                continue;
            blocked[index] = true;
            for (int waiting : this.layout.waiters[index])
                queue.add(waiting);
        }
    }

    boolean isBlocked(int index)
    {
        for (int level = 0; level <= this.layout.levels[index]; level++)
        {
            if (this.blocked[level][index])
                return true;
        }
        return false;
    }

    /**
     * Forgets those of an item of the generator's stream, which is over.
     */
    void clear(int generator)
    {
        Arrays.fill(this.blocked[this.layout.levels[generator] + 1], generator + 1, this.layout.endOf(generator), false);
    }

    /**
     * Forgets those of an item of the generator's stream, which goes on later.
     *
     * @return what to give back to {@link #restore}
     */
    boolean[] take(int generator)
    {
        boolean[] taken = Arrays.copyOfRange(this.blocked[this.layout.levels[generator] + 1], generator + 1, this.layout.endOf(generator));
        this.clear(generator);
        return taken;
    }

    void restore(int generator, boolean[] taken)
    {
        System.arraycopy(taken, 0, this.blocked[this.layout.levels[generator] + 1], generator + 1, taken.length);
    }
}
