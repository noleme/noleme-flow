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

    /**
     * The latest value in a window, for each key. The window's distance is also how long a value is kept: it is dropped
     * once the stream that joins has gone past it by that much.
     */
    public static <O, T> Keyed<O, T> of(Window.Keyed<O, T> window)
    {
        return new Keyed<>(window);
    }

    /**
     * The latest value of a window, for each key.
     */
    public record Keyed<O, T>(Window.Keyed<O, T> window)
    {
        public Keyed
        {
            Objects.requireNonNull(window, "window cannot be null");
        }
    }
}
