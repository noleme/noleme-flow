package com.noleme.flow.state;

import com.noleme.flow.actor.transformer.Transformer;
import com.noleme.flow.annotation.Experimental;
import com.noleme.flow.state.store.StateStore;

/**
 * Turns values into bytes and back, so that a {@link StateStore} can hold them outside of memory. A value read back is a
 * copy. A null value is never given to a codec. A runtime's concurrent runs share its codecs, so a codec must be
 * thread-safe.
 */
@Experimental
public interface Codec<T>
{
    byte[] encode(T value) throws Exception;

    T decode(byte[] bytes) throws Exception;

    static <T> Codec<T> of(Transformer<T, byte[]> encode, Transformer<byte[], T> decode)
    {
        return new Codec<>() {
            @Override
            public byte[] encode(T value) throws Exception
            {
                return encode.transform(value);
            }

            @Override
            public T decode(byte[] bytes) throws Exception
            {
                return decode.transform(bytes);
            }
        };
    }
}
