package com.noleme.flow.internal.execution;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.internal.model.NodeId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * What a run keeps of its streams, which may never end: orders that read rates in a window, and start a stream of lines.
 */
class GeneratorsTest
{
    private static final NodeId ORDERS = new NodeId("orders", Optional.of("orders"), "orders");
    private static final NodeId LINES = new NodeId("lines", Optional.of("lines"), "lines");
    private static final NodeId RATES = new NodeId("rates", Optional.of("rates"), "rates");

    private final Generators generators = new Generators(Map.of(ORDERS, Set.of(RATES)), new Restarts(Set.of(), Map.of(), Set.of()));

    @Test
    void testNothingIsLeftOfWhatIsDone() throws Exception
    {
        for (int i = 0; i < 3; i++)
            this.generators.itemClosed(this.order(i, new Closeable()), false);

        Assertions.assertEquals(0, this.generators.size());
    }

    /* As a window does when a stream starts over: the lines accumulated in the order aren't done either, and never will be */
    @Test
    void testNothingIsLeftOfWhatIsHeldOnceItStartsOver() throws Exception
    {
        var orders = new Slot(ORDERS, Scope.ROOT);
        this.generators.created(orders, new Rewinding());
        var lines = new Closeable();
        var order = this.order(0, lines);
        this.generators.keep(order);
        this.generators.itemClosed(order, false);
        Assertions.assertEquals(Optional.empty(), this.generators.nextClosing());

        this.generators.restarted(Set.of(orders), Set.of());

        Assertions.assertEquals(Optional.of(new Closing(new Slot(LINES, order), lines)), this.generators.nextClosing());
        Assertions.assertEquals(1, this.generators.size(), "more is left than the generator that starts over");
    }

    /**
     * @return an order whose two lines were accumulated in it, and aren't done before it is
     */
    private Scope.Item order(long index, Generator<Integer> lines) throws StepFailure
    {
        var order = new Scope.Item(Scope.ROOT, ORDERS, index);
        this.generators.generated(order, () -> {});
        this.generators.created(new Slot(LINES, order), lines);
        for (int i = 0; i < 2; i++)
        {
            var line = new Scope.Item(order, LINES, i);
            this.generators.generated(line, () -> {});
            this.generators.itemClosed(line, true);
        }
        this.generators.streamClosed(new Slot(LINES, order));
        return order;
    }

    private static final class Rewinding implements Generator<Integer>, Rewindable
    {
        @Override
        public Next<Integer> next()
        {
            return Next.restart();
        }

        @Override
        public void rewind() {}
    }

    private static final class Closeable implements Generator<Integer>, AutoCloseable
    {
        @Override
        public Next<Integer> next()
        {
            return Next.end();
        }

        @Override
        public void close() {}
    }
}
