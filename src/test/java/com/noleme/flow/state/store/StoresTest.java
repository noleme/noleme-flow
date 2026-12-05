package com.noleme.flow.state.store;

import com.noleme.flow.Concurrency;
import com.noleme.flow.ParallelOptions;
import com.noleme.flow.PipelineOptions;
import com.noleme.flow.state.Codec;
import com.noleme.flow.state.Codecs;
import com.noleme.flow.state.FlowFingerprint;
import com.noleme.flow.state.StateKey;
import com.noleme.flow.state.StepId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

/**
 * The stores the library ships. The contract suite also runs with the default one, and off-heap.
 */
class StoresTest
{
    static Stream<StateStore> stores()
    {
        return Stream.of(new OffHeapStore(), new OnHeapStore(), new SplitStore(2, new OnHeapStore(), new OffHeapStore()));
    }

    @ParameterizedTest
    @MethodSource("stores")
    void testValuesAreReadBackUntilTheyAreRemoved(StateStore store) throws Exception
    {
        for (int i = 0; i < 5; i++)
            store.put(key(i), bytes(i));
        store.remove(key(1));
        store.remove(key(4));

        for (int i : List.of(0, 2, 3))
            Assertions.assertArrayEquals(bytes(i), store.get(key(i)));

        /* With values left */
        store.close();
    }

    @ParameterizedTest
    @MethodSource("stores")
    void testEachReadIsACopy(StateStore store) throws Exception
    {
        for (int size : List.of(1, 10))
        {
            store.put(key(size), bytes(size));
            store.get(key(size))[0] = 42;

            Assertions.assertArrayEquals(bytes(size), store.get(key(size)));
        }
        store.close();
    }

    @Test
    void testAnOffHeapStoreRefusesWhatGoesOverItsLimit()
    {
        try (var store = new OffHeapStore(10)) {
            store.put(key(0), bytes(4));
            store.put(key(1), bytes(6));

            var full = Assertions.assertThrows(IllegalStateException.class, () -> store.put(key(2), bytes(1)));
            Assertions.assertEquals("the off-heap store is full: it holds 10 of its 10 bytes, and can't take 1 more", full.getMessage());

            /* What was refused isn't counted, and what is removed makes room */
            store.remove(key(0));
            store.put(key(2), bytes(4));
            Assertions.assertArrayEquals(bytes(4), store.get(key(2)));
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> new OffHeapStore(0));
    }

    @Test
    void testASplitStoreSortsValuesBySize() throws Exception
    {
        var small = new MapStore();
        var large = new MapStore();
        var store = new SplitStore(10, small, large);

        store.put(key(0), bytes(10));
        store.put(key(1), bytes(11));

        Assertions.assertEquals(List.of(key(0)), small.keys());
        Assertions.assertEquals(List.of(key(1)), large.keys());

        store.remove(key(1));
        /* The same key again, on the other side */
        store.put(key(1), bytes(1));
        Assertions.assertArrayEquals(bytes(1), store.get(key(1)));
        Assertions.assertEquals(List.of(), large.keys());

        store.close();
        Assertions.assertTrue(small.isClosed() && large.isClosed());
    }

    @Test
    void testASplitStoreClosesBothStoresEvenIfOneFails()
    {
        var small = new MapStore();
        var large = new MapStore();
        /* Closing it again fails */
        large.close();

        Assertions.assertThrows(IllegalStateException.class, () -> new SplitStore(10, small, large).close());
        Assertions.assertTrue(small.isClosed());
    }

    @Test
    void testValuesAreSplitBySizeByDefault()
    {
        var codecs = Codecs.of(byte[].class, Codec.of(b -> b, b -> b));
        var flow = new FlowFingerprint("");

        Assertions.assertInstanceOf(SplitStore.class, new PipelineOptions().withStore(codecs).storage().orElseThrow().store().apply(flow));
        Assertions.assertInstanceOf(SplitStore.class, ParallelOptions.of(Concurrency.of(1)).withStore(codecs).storage().orElseThrow().store().apply(flow));
    }

    private static StateKey key(long item)
    {
        return new StateKey(new StepId(3), List.of(item));
    }

    /* That many bytes, all different */
    private static byte[] bytes(int size)
    {
        var bytes = new byte[size];
        for (int i = 0; i < size; i++)
            bytes[i] = (byte) (i + 1);
        return bytes;
    }
}
