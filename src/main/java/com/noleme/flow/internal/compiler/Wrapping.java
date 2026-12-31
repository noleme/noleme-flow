package com.noleme.flow.internal.compiler;

import com.noleme.flow.Wrapper;
import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.internal.definition.Opening;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.interruption.InterruptionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Has a step's actor called through what {@code with(…)} gave its node. The step stays of the same kind, so the runtimes have
 * nothing to know of it.
 */
record Wrapping(Wrapper wrapper)
{
    private static final Logger logger = LoggerFactory.getLogger(Wrapping.class);

    /**
     * What a wrapper is given for an interruption, which it would take for a failure if it was thrown.
     */
    private enum Interrupted { INTERRUPTED }

    Step around(Step step)
    {
        return switch (step) {
            case Step.Extract(var id, Opening.From<?>(var actor)) -> new Step.Extract(id, new Opening.From<>(() -> this.open(actor::extract)));
            case Step.Extract(var id, var actor) -> new Step.Extract(id, this.around(actor));
            case Step.Transform(var id, Object actor, var input) when actor instanceof Opening.Through<?, ?> opening -> new Step.Transform(id, Steps.erase(this.around(opening)), input);
            case Step.Transform(var id, var actor, var input) -> new Step.Transform(id, value -> this.call(() -> actor.transform(value)), input);
            case Step.Combine(var id, var actor, var left, var right) -> new Step.Combine(id, (l, r) -> this.call(() -> actor.transform(l, r)), left, right);
            case Step.CombineSoFar(var id, var actor, var input, var latest) -> new Step.CombineSoFar(id, (l, r) -> this.call(() -> actor.transform(l, r)), input, latest);
            case Step.CombineWithin(var id, var actor, var input, var read, var span, var taken) -> new Step.CombineWithin(id, (l, r) -> this.call(() -> actor.transform(l, r)), input, read, span, taken);
            case Step.Match(var id, var actor, var left, var right, var span, var maxParallelism) -> new Step.Match(id, (l, r) -> this.call(() -> actor.transform(l, r)), left, right, span, maxParallelism);
            case Step.FirstOf(var id, var candidates, var fallback) -> new Step.FirstOf(id, candidates, fallback.map(this::around));
            case Step.Load(var id, var actor, var input) -> new Step.Load(id, value -> this.call(() -> {
                actor.load(value);
                return null;
            }), input);
            /* Their nodes don't have a with(…), or refuse it */
            case Step.ReadInput _, Step.ItemTime _, Step.ItemKey _, Step.Collect _, Step.Generate _, Step.Accumulate _, Step.AccumulateWindow _, Step.Caught _ -> step;
        };
    }

    private Extractor<?> around(Extractor<?> actor)
    {
        return () -> this.call(actor::extract);
    }

    private <I, R extends AutoCloseable> Opening.Through<I, R> around(Opening.Through<I, R> opening)
    {
        return new Opening.Through<>(value -> this.open(() -> opening.actor().transform(value)));
    }

    @SuppressWarnings("unchecked")
    private <O> O call(Callable<O> step) throws Exception
    {
        Object value = this.wrapper.call(() -> {
            try {
                return step.call();
            }
            catch (InterruptionException _) {
                return Interrupted.INTERRUPTED;
            }
        });
        if (value == Interrupted.INTERRUPTED)
            throw InterruptionException.interrupt();
        return (O) value;
    }

    /**
     * The run only knows of the resource it's given: those of the other attempts are closed here, even if they come later.
     */
    private <R extends AutoCloseable> R open(Callable<R> step) throws Exception
    {
        var attempts = new Attempts();
        R kept = null;
        try {
            kept = this.call(() -> attempts.opened(step.call()));
            return kept;
        }
        finally {
            attempts.closeAllBut(kept);
        }
    }

    /**
     * What the attempts at opening a resource opened. A wrapper may leave one running, on a thread of its own.
     */
    private static final class Attempts
    {
        private final List<AutoCloseable> opened = new ArrayList<>();
        private boolean isOver;

        synchronized <R extends AutoCloseable> R opened(R resource)
        {
            if (this.isOver)
                close(resource);
            else
                this.opened.add(resource);
            return resource;
        }

        synchronized void closeAllBut(AutoCloseable kept)
        {
            this.isOver = true;
            this.opened.stream().filter(resource -> resource != kept).forEach(Attempts::close);
        }

        private static void close(AutoCloseable resource)
        {
            try {
                /* Null if there was nothing to open, which only fails the step if it's what the wrapper returns */
                if (resource != null)
                    resource.close();
            }
            catch (Exception e) {
                logger.warn("What an attempt at open(…) opened, and isn't used, can't be closed", e);
            }
        }
    }
}
