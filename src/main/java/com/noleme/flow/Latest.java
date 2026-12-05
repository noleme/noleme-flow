package com.noleme.flow;

import com.noleme.flow.actor.transformer.BiTransformer;
import com.noleme.flow.annotation.Experimental;

import java.util.Objects;

/**
 * The latest value of another stream, as an input of {@link FlowOut#join(Latest, BiTransformer)}: among the items whose
 * value is there when the join runs, the one generated last.
 *
 * @param stream the node whose latest value is read
 */
@Experimental
public record Latest<T>(FlowOut<T> stream)
{
    public Latest
    {
        Objects.requireNonNull(stream, "stream cannot be null");
    }

    public static <T> Latest<T> of(FlowOut<T> stream)
    {
        return new Latest<>(stream);
    }
}
