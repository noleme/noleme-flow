package com.noleme.flow.impl.pipeline;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Queue;
import java.util.stream.IntStream;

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
     * Blocks the steps that wait for one that interrupted, directly or not, apart from those that go on with what there is.
     *
     * @param from the first index it may block, the rest of the run being out of its scope
     * @param to the index after the last one it may block
     */
    void block(int interrupted, int from, int to)
    {
        this.block(this.layout.blocks[interrupted], interrupted, from, to);
    }

    /**
     * Same as {@link #block(int, int, int)}, for a step that failed: the error branch that handles the failure isn't blocked.
     *
     * @param taken the index of the first step of this branch
     */
    void blockAllBut(int taken, int failed, int from, int to)
    {
        this.block(IntStream.of(this.layout.blocks[failed]).filter(waiting -> waiting != taken).toArray(), failed, from, to);
    }

    /**
     * Blocks the error branches of a step that didn't fail.
     */
    void blockBranches(int completed, int from, int to)
    {
        if (this.layout.branches[completed] != null)
            this.block(this.layout.branches[completed], completed, from, to);
    }

    /**
     * Blocks a step whose error branch isn't used, along with the steps that wait for it.
     */
    void leaveOut(int index, int from, int to)
    {
        this.block(new int[] { index }, index, from, to);
    }

    /**
     * @param first the steps to block, along with the ones that wait for them
     * @param ended the step that has ended: the others are only blocked within its scope
     */
    private void block(int[] first, int ended, int from, int to)
    {
        boolean[] blocked = this.blocked[this.layout.levels[ended] + (this.layout.steps[ended].startsStream() ? 1 : 0)];
        Queue<Integer> queue = new ArrayDeque<>();
        for (int waiting : first)
            queue.add(waiting);
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (index < from || index >= to || blocked[index])
                continue;
            blocked[index] = true;
            for (int waiting : this.layout.blocks[index])
                queue.add(waiting);
        }
    }

    /**
     * @return whether the step can run after an interruption, but belongs to error branches that aren't used
     */
    boolean isOutOfBranch(int index)
    {
        for (int[] starts : this.layout.starts[index])
        {
            if (IntStream.of(starts).noneMatch(this::isBlocked))
                return false;
        }
        return true;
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
