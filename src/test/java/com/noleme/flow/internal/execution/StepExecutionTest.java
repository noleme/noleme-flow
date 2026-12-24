package com.noleme.flow.internal.execution;

import com.noleme.flow.Watermarks;
import com.noleme.flow.actor.extractor.ExtractionException;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.Input;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

class StepExecutionTest
{
    private static final NodeId A = new NodeId("a", Optional.of("a"), "a");
    private static final NodeId B = new NodeId("b", Optional.of("b"), "b");
    private static final Slot SLOT = new Slot(A, Scope.ROOT);

    @Test
    void testReadInput()
    {
        var key = Input.key(Integer.class);

        Assertions.assertEquals(new Outcome.Completed(SLOT, 3), execute(new Step.ReadInput(A, key), List.of(), Input.of(key, 3)));
        var missing = Assertions.assertInstanceOf(Outcome.Failed.class, execute(new Step.ReadInput(A, key), List.of(), Input.empty()));
        Assertions.assertInstanceOf(ExtractionException.class, missing.error());
    }

    @Test
    void testActorsCompleteInterruptOrFail()
    {
        var boom = new IllegalStateException("boom");

        Assertions.assertEquals(new Outcome.Completed(SLOT, 1), execute(new Step.Extract(A, () -> 1), List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Interrupted(SLOT), execute(new Step.Extract(A, () -> { throw interrupt(); }), List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(new Step.Extract(A, () -> { throw boom; }), List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, 4), execute(new Step.Transform(A, i -> (int) i + 1, B), List.of(3), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, "3 none"), execute(new Step.CombineSoFar(A, (x, latest) -> x + " " + ((Optional<?>) latest).map(Object::toString).orElse("none"), B, B), List.of(3, Optional.empty()), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, 7), execute(new Step.Combine(A, (x, y) -> (int) x + (int) y, B, B), List.of(3, 4), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, "v"), execute(new Step.Collect(A, "out", B), List.of("v"), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, 3), execute(new Step.Accumulate(A, items -> items.size(), B), List.of(List.of(1, 2, 3)), Input.empty()));
    }

    /* The runtimes run it item by item, which comes to what it makes of all of them at once */
    @Test
    void testAnAccumulationThatAddsUpItsItems() throws Exception
    {
        var boom = new IllegalStateException("boom");
        var folding = new Folding<Object, Object>(() -> 1, (total, item) -> switch ((int) item) {
            case 0 -> throw interrupt();
            case -1 -> throw boom;
            default -> 10 * (int) total + (int) item;
        });
        var step = new Step.Accumulate(A, folding, B);

        Assertions.assertEquals(new Outcome.Completed(SLOT, 1), execute(step, List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, 12), execute(step, List.of(1, 2), Input.empty()));
        Assertions.assertEquals(new Outcome.Interrupted(SLOT), execute(step, List.of(12, 0), Input.empty()));
        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(step, List.of(12, -1), Input.empty()));

        Assertions.assertEquals(123, folding.accumulate(List.of(2, 0, 3)));
        Assertions.assertSame(boom, Assertions.assertThrows(IllegalStateException.class, () -> folding.accumulate(List.of(2, -1))));
    }

    @Test
    void testLoadHasNoValue()
    {
        var loaded = new ArrayList<>();

        Assertions.assertEquals(new Outcome.Completed(SLOT, null), execute(new Step.Load(A, loaded::add, B), List.of("v"), Input.empty()));
        Assertions.assertEquals(List.of("v"), loaded);
    }

    @Test
    void testErrorsPropagateAsIs()
    {
        var error = new AssertionError("actor error");

        Assertions.assertSame(error, Assertions.assertThrows(AssertionError.class, () -> execute(new Step.Extract(A, () -> { throw error; }), List.of(), Input.empty())));
    }

    @Test
    void testGeneratorIsCreatedOnFirstActivationOnly()
    {
        var created = new AtomicInteger();
        var step = new Step.Generate(A, input -> {
            created.incrementAndGet();
            return new Items<>(((List<?>) input).iterator());
        }, Optional.of(B), 1);

        var first = Assertions.assertInstanceOf(Outcome.Generated.class, execute(step, List.of(List.of("x", "y")), Input.empty()));
        Assertions.assertEquals(Next.item("x"), first.next());

        var second = Assertions.assertInstanceOf(Outcome.Generated.class, StepExecution.execute(step, SLOT, List.of(List.of("x", "y")), Input.empty(), Optional.of(first.generator())));
        Assertions.assertEquals(Next.item("y"), second.next());
        var third = Assertions.assertInstanceOf(Outcome.Generated.class, StepExecution.execute(step, SLOT, List.of(), Input.empty(), Optional.of(first.generator())));
        Assertions.assertEquals(Next.end(), third.next());
        Assertions.assertEquals(1, created.get());
    }

    @Test
    void testNewGeneratorWithNothingToGenerate()
    {
        var step = new Step.Generate(A, _ -> new Items<>(List.of().iterator()), Optional.empty(), 1);

        var outcome = Assertions.assertInstanceOf(Outcome.Generated.class, execute(step, List.of(), Input.empty()));

        Assertions.assertEquals(Next.end(), outcome.next());
    }

    /* An interruption stops the stream, as Next.stop() does: only Next.end() says that it's complete */
    @Test
    void testInterruptedNextStopsTheStream()
    {
        Generator<?> generator = () -> { throw interrupt(); };
        var step = new Step.Generate(A, _ -> generator, Optional.empty(), 1);

        Assertions.assertEquals(new Outcome.Generated(SLOT, generator, Next.stop()), execute(step, List.of(), Input.empty()));
    }

    @Test
    void testTimedSteps()
    {
        var time = Instant.ofEpochSecond(3);
        var watermarks = Watermarks.bounded(Duration.ZERO);

        Assertions.assertEquals(new Outcome.Timed(SLOT, 3, time), execute(new Step.ItemTime(A, i -> Instant.ofEpochSecond((int) i), B, watermarks), List.of(3), Input.empty()));
        Assertions.assertEquals(new Outcome.Interrupted(SLOT), execute(new Step.ItemTime(A, _ -> { throw interrupt(); }, B, watermarks), List.of(3), Input.empty()));
        var failed = Assertions.assertInstanceOf(Outcome.Failed.class, execute(new Step.ItemTime(A, _ -> null, B, watermarks), List.of(3), Input.empty()));
        Assertions.assertTrue(failed.error().getMessage().startsWith("The time of an item can't be null"), failed.error().getMessage());
        Assertions.assertEquals(new Outcome.Completed(SLOT, "k3"), execute(new Step.ItemKey(A, i -> "k" + i, B), List.of(3), Input.empty()));

        var side = new Step.Side(B, B);
        Assertions.assertEquals(new Outcome.Completed(SLOT, "3-4"), execute(new Step.Match(A, (x, y) -> x + "-" + y, side, side, new Step.Span(Duration.ZERO, Duration.ZERO), 1), List.of(3, 4), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, "3-Optional[4]"), execute(new Step.CombineWithin(A, (x, y) -> x + "-" + y, side, side, new Step.Span(Duration.ZERO, Duration.ZERO), Step.Taken.LATEST), List.of(3, Optional.of(4)), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, time + "-[1, 2]"), execute(new Step.AccumulateWindow(A, (x, y) -> x + "-" + y, B, Duration.ofHours(1)), List.of(time, List.of(1, 2)), Input.empty()));
    }

    /* A supplier that interrupts creates no generator: its stream doesn't start */
    @Test
    void testInterruptedSupplier()
    {
        var step = new Step.Generate(A, _ -> { throw interrupt(); }, Optional.empty(), 1);

        Assertions.assertEquals(new Outcome.Interrupted(SLOT), execute(step, List.of(), Input.empty()));
    }

    @Test
    void testGeneratorFailures()
    {
        var boom = new IllegalStateException("boom");

        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(new Step.Generate(A, _ -> { throw boom; }, Optional.empty(), 1), List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(new Step.Generate(A, _ -> () -> { throw boom; }, Optional.empty(), 1), List.of(), Input.empty()));
        var nulled = Assertions.assertInstanceOf(Outcome.Failed.class, execute(new Step.Generate(A, _ -> () -> null, Optional.empty(), 1), List.of(), Input.empty()));
        Assertions.assertTrue(nulled.error().getMessage().contains("returned null"), nulled.error().getMessage());
    }

    private static Outcome execute(Step step, List<Object> inputs, Input input)
    {
        return StepExecution.execute(step, SLOT, inputs, input, Optional.empty());
    }

    private record Items<T>(Iterator<T> iterator) implements Generator<T>
    {
        @Override
        public Next<T> next()
        {
            return this.iterator.hasNext() ? Next.item(this.iterator.next()) : Next.end();
        }
    }
}
