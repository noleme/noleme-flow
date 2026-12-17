package com.noleme.flow.internal.definition;

import com.noleme.flow.actor.extractor.Extractor;
import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.internal.model.Step;

import java.util.Objects;

/**
 * The actor of a node that opens a resource. The runtime closes it with the scope it was opened in: an item, or the run.
 */
public sealed interface Opening
{
    record From<R extends AutoCloseable>(Extractor<R> actor) implements Opening, Extractor<R>
    {
        public From
        {
            Objects.requireNonNull(actor, "actor cannot be null");
        }

        @Override
        public R extract() throws Exception
        {
            return opened(this.actor.extract());
        }
    }

    record Through<I, R extends AutoCloseable>(Transformer<I, R> actor) implements Opening, Transformer<I, R>
    {
        public Through
        {
            Objects.requireNonNull(actor, "actor cannot be null");
        }

        @Override
        public R transform(I input) throws Exception
        {
            return opened(this.actor.transform(input));
        }
    }

    /**
     * Fails where there was nothing to open, rather than in the step that would read it.
     */
    private static <R> R opened(R resource)
    {
        return Objects.requireNonNull(resource, "what an open(…) returns cannot be null");
    }

    /**
     * @return whether the step opens a resource
     */
    static boolean isDoneBy(Step step)
    {
        return switch (step) {
            case Step.Extract(_, var actor) -> actor instanceof Opening;
            case Step.Transform(_, Object actor, _) -> actor instanceof Opening;
            default -> false;
        };
    }
}
