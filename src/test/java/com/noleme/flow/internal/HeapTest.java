package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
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
        Generator<Integer> generator = new Generator<>() {
            @Override
            public boolean hasNext()
            {
                return false;
            }

            @Override
            public Integer generate()
            {
                return 1;
            }
        };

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

    private static Scope item(long index)
    {
        return new Scope.Item(Scope.ROOT, GENERATOR, index);
    }
}
