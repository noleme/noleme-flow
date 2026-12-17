package com.noleme.flow.impl.parallel;

import com.noleme.flow.compiler.RunException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;

/**
 * What failed during a run, in the order the loop learned it.
 */
final class Failures
{
    private final List<Failure> failures = new ArrayList<>();

    void add(Failure failure)
    {
        this.failures.add(failure);
    }

    void addAll(Collection<Failure> failures)
    {
        this.failures.addAll(failures);
    }

    boolean isEmpty()
    {
        return this.failures.isEmpty();
    }

    /**
     * Throws the run's failure, if any: an {@link Error} wins, otherwise the first failure does, and the others are
     * suppressed.
     */
    void throwFirst() throws RunException
    {
        if (this.failures.isEmpty())
            return;

        var first = this.failures.stream()
            .filter(failure -> failure.cause() instanceof Error)
            .findFirst()
            .orElse(this.failures.getFirst())
        ;
        if (first.cause() instanceof Error error)
        {
            this.suppressOthers(first, error);
            throw error;
        }
        var thrown = new RunException(first.message(), first.cause());
        this.suppressOthers(first, thrown);
        throw thrown;
    }

    private void suppressOthers(Failure first, Throwable thrown)
    {
        /* The same exception can fail several slots */
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        seen.add(first.cause());
        for (Failure failure : this.failures)
        {
            if (seen.add(failure.cause()))
                thrown.addSuppressed(failure.cause());
        }
    }
}
