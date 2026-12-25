package com.noleme.flow.internal.definition;

import com.noleme.flow.actor.accumulator.Accumulator;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.interruption.InterruptionException;

import java.util.Collection;
import java.util.Objects;

/**
 * An accumulation that adds up its items: the runtimes give them as they come, rather than all at once.
 *
 * @param initial makes what it starts with, for each stream it accumulates
 * @param add gives what follows from what was added up so far, and one more item
 */
public record Folding<I, S>(Extractor<S> initial, BiTransformer<S, I, S> add) implements Accumulator<I, S>
{
    public Folding
    {
        Objects.requireNonNull(initial, "initial cannot be null");
        Objects.requireNonNull(add, "add cannot be null");
    }

    public S start() throws Exception
    {
        try {
            return this.initial.extract();
        }
        catch (InterruptionException e) {
            throw new IllegalStateException("What an accumulation starts with can't interrupt: to skip what follows, interruptIf goes after it", e);
        }
    }

    @Override
    public S accumulate(Collection<I> items) throws Exception
    {
        S state = this.start();
        for (I item : items)
        {
            try {
                state = this.add.transform(state, item);
            }
            catch (InterruptionException _) {
                /* It leaves that item out */
            }
        }
        return state;
    }
}
