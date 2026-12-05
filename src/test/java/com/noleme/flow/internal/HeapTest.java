package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

class HeapTest
{
    private static final NodeId STEP = new NodeId("step", Optional.of("step"));
    private static final NodeId GENERATOR = new NodeId("generator", Optional.of("generator"));

    @Test
    void testValueGoesAwayAfterItsLastConsumer()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, Scope.ROOT), "v", 2);

        Assertions.assertEquals("v", heap.consume(STEP, Scope.ROOT));
        Assertions.assertEquals("v", heap.consume(STEP, Scope.ROOT));
        Assertions.assertEquals(0, heap.size());
        Assertions.assertThrows(IllegalStateException.class, () -> heap.consume(STEP, Scope.ROOT));
    }

    @Test
    void testValueWithoutConsumersIsNotKept()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, Scope.ROOT), "v", 0);

        Assertions.assertEquals(0, heap.size());
    }

    @Test
    void testNullIsAValue()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, Scope.ROOT), null, 1);

        Assertions.assertNull(heap.consume(STEP, Scope.ROOT));
    }

    /* A single value joined into a stream is read by every item */
    @Test
    void testItemReadsFromItsEnclosingScopeWithoutConsuming()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, Scope.ROOT), "shared", 1);

        Assertions.assertEquals("shared", heap.consume(STEP, item(0)));
        Assertions.assertEquals("shared", heap.consume(STEP, item(1)));
        Assertions.assertEquals(1, heap.size());
    }

    @Test
    void testItemValueShadowsTheEnclosingOne()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, Scope.ROOT), "root", 1);
        heap.push(new Slot(STEP, item(0)), "item", 1);

        Assertions.assertEquals("item", heap.consume(STEP, item(0)));
        Assertions.assertEquals("root", heap.consume(STEP, item(0)));
    }

    @Test
    void testConsumeAllFollowsGenerationOrderAndSkipsInterruptedItems()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, item(2)), "c", 1);
        heap.push(new Slot(STEP, item(0)), "a", 1);
        heap.push(new Slot(STEP, item(3)), "d", 1);

        Assertions.assertEquals(List.of("a", "c", "d"), heap.consumeAll(STEP, GENERATOR, Scope.ROOT, 4));
        Assertions.assertEquals(0, heap.size());
    }

    /* Two accumulators on the same stream step each receive every item */
    @Test
    void testConsumeAllCountsOneConsumptionPerCall()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, item(0)), "a", 2);
        heap.push(new Slot(STEP, item(1)), "b", 2);

        Assertions.assertEquals(List.of("a", "b"), heap.consumeAll(STEP, GENERATOR, Scope.ROOT, 2));
        Assertions.assertEquals(List.of("a", "b"), heap.consumeAll(STEP, GENERATOR, Scope.ROOT, 2));
        Assertions.assertEquals(0, heap.size());
    }

    @Test
    void testGeneratorRegistry()
    {
        var heap = new Heap();
        Generator<Integer> generator = Next::end;

        Assertions.assertEquals(Optional.empty(), heap.generator(GENERATOR, Scope.ROOT));
        heap.keepGenerator(GENERATOR, Scope.ROOT, generator);
        Assertions.assertSame(generator, heap.generator(GENERATOR, Scope.ROOT).orElseThrow());
        heap.dropGenerator(GENERATOR, Scope.ROOT);
        Assertions.assertEquals(Optional.empty(), heap.generator(GENERATOR, Scope.ROOT));
    }

    /* A closed item's value, also read by a step that was blocked: only its accumulator will still read it */
    @Test
    void testRetainKeepsAValueForTheConsumersStillToCome()
    {
        var heap = new Heap();
        heap.push(new Slot(STEP, item(0)), "a", 2);
        heap.push(new Slot(STEP, item(1)), "b", 1);

        heap.retain(new Slot(STEP, item(0)), 1);
        heap.retain(new Slot(STEP, item(1)), 0);
        heap.retain(new Slot(STEP, item(2)), 1);

        Assertions.assertEquals(List.of("a"), heap.consumeAll(STEP, GENERATOR, Scope.ROOT, 3));
        Assertions.assertEquals(0, heap.size());
    }

    /* The latest value outlives its consumers and its item, until the next one replaces it */
    @Test
    void testLatestIsReplaced()
    {
        var heap = new Heap();
        Assertions.assertEquals(Optional.empty(), heap.latest(STEP));

        heap.pushLatest(new Slot(STEP, item(0)), "a", 1);
        Assertions.assertEquals("a", heap.consume(STEP, item(0)));
        heap.retain(new Slot(STEP, item(0)), 0);
        Assertions.assertEquals(Optional.of("a"), heap.latest(STEP));
        Assertions.assertEquals(Optional.of("a"), heap.latest(STEP));

        heap.pushLatest(new Slot(STEP, item(1)), "b", 0);
        Assertions.assertEquals(Optional.of("b"), heap.latest(STEP));
        Assertions.assertEquals(1, heap.size());

        heap.pushLatest(new Slot(STEP, item(2)), null, 0);
        Assertions.assertEquals(Optional.empty(), heap.latest(STEP));
        Assertions.assertEquals(1, heap.size());
        Assertions.assertFalse(heap.holdsItemValues());
    }

    /* Items may complete out of order: the latest value is the one generated last */
    @Test
    void testAnEarlierItemDoesntReplaceTheLatest()
    {
        var heap = new Heap();
        heap.pushLatest(new Slot(STEP, item(1)), "b", 0);
        heap.pushLatest(new Slot(STEP, item(0)), "a", 1);

        Assertions.assertEquals(Optional.of("b"), heap.latest(STEP));
        Assertions.assertTrue(heap.holdsItemValues());
        Assertions.assertEquals("a", heap.consume(STEP, item(0)));
        Assertions.assertFalse(heap.holdsItemValues());
        Assertions.assertEquals(1, heap.size());
    }

    /* Replaced before its item closed: what still consumes it there finds it */
    @Test
    void testAReplacedValueStaysForItsConsumers()
    {
        var heap = new Heap();
        heap.pushLatest(new Slot(STEP, item(0)), "a", 1);
        heap.pushLatest(new Slot(STEP, item(1)), "b", 0);

        Assertions.assertEquals("a", heap.consume(STEP, item(0)));
        Assertions.assertEquals(1, heap.size());
    }

    /* Being read as the latest value takes nothing from the accumulators, whichever comes first */
    @Test
    void testLatestLeavesTheAccumulatorsTheirValues()
    {
        var heap = new Heap();
        for (int i = 0; i < 3; i++)
        {
            heap.pushLatest(new Slot(STEP, item(i)), i, 1);
            heap.retain(new Slot(STEP, item(i)), 1);
        }

        Assertions.assertEquals(List.of(0, 1, 2), heap.consumeAll(STEP, GENERATOR, Scope.ROOT, 3));
        Assertions.assertEquals(Optional.of(2), heap.latest(STEP));
        Assertions.assertEquals(1, heap.size());
    }

    private static Scope item(long index)
    {
        return new Scope.Item(Scope.ROOT, GENERATOR, index);
    }
}
