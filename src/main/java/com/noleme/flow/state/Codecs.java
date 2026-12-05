package com.noleme.flow.state;

import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.store.StateStore;

import java.util.Objects;
import java.util.Optional;

/**
 * Which values can be encoded, and how: a value that has a codec goes to the run's {@link StateStore}, and any other
 * stays live in memory.
 * <p>
 * {@link #of} and {@link #and} pick a codec by type. Implement this interface for another rule, such as a serializer that
 * handles many types at once. A runtime's concurrent runs share its codecs, so an implementation must be thread-safe.
 */
@Experimental
@FunctionalInterface
public interface Codecs
{
    /**
     * @param value never null
     * @return the codec to encode this value with, and to read it back with, or empty if it stays in memory
     */
    Optional<Codec<Object>> find(Object value);

    /**
     * Encodes the values of a type, subtypes included. A type is a class, which can't tell a {@code List<A>} from a
     * {@code List<B>}: give such a value a record of its own.
     */
    @SuppressWarnings("unchecked")
    static <T> Codecs of(Class<T> type, Codec<T> codec)
    {
        Objects.requireNonNull(type, "type cannot be null");
        Objects.requireNonNull(codec, "codec cannot be null");
        var found = Optional.of((Codec<Object>) codec);
        return value -> type.isInstance(value) ? found : Optional.empty();
    }

    /**
     * @return these codecs, then one for the values of another type that they don't cover
     */
    default <T> Codecs and(Class<T> type, Codec<T> codec)
    {
        var next = of(type, codec);
        return value -> this.find(value).or(() -> next.find(value));
    }
}
