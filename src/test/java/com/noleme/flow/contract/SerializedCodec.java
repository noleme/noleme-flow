package com.noleme.flow.contract;

import com.noleme.flow.state.Codec;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Encodes any value: through Java serialization, or, for one that isn't serializable, as its position in a list that
 * holds it live. It lets every contract test run with its values in a store, whatever they are.
 */
final class SerializedCodec implements Codec<Object>
{
    /* Guarded by itself: a runtime's runs may be concurrent, and share its codec */
    private final List<Object> live = new ArrayList<>();

    private static final byte SERIALIZED = 0;
    private static final byte LIVE = 1;

    @Override
    public byte[] encode(Object value) throws IOException
    {
        var bytes = new ByteArrayOutputStream();
        bytes.write(SERIALIZED);
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(value);
        }
        catch (NotSerializableException _) {
            synchronized (this.live) {
                this.live.add(value);
                return ByteBuffer.allocate(5).put(LIVE).putInt(this.live.size() - 1).array();
            }
        }
        return bytes.toByteArray();
    }

    @Override
    public Object decode(byte[] bytes) throws IOException, ClassNotFoundException
    {
        if (bytes[0] == LIVE)
        {
            synchronized (this.live) {
                return this.live.get(ByteBuffer.wrap(bytes, 1, 4).getInt());
            }
        }
        try (var input = new ObjectInputStream(new ByteArrayInputStream(bytes, 1, bytes.length - 1))) {
            return input.readObject();
        }
    }
}
