package com.noleme.flow.internal;

import com.noleme.flow.actor.extractor.ExtractionException;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.io.input.Input;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

class StepExecutionTest
{
    private static final NodeId A = new NodeId("a", Optional.of("a"));
    private static final NodeId B = new NodeId("b", Optional.of("b"));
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
        Assertions.assertEquals(new Outcome.Completed(SLOT, 7), execute(new Step.Combine(A, (x, y) -> (int) x + (int) y, B, B), List.of(3, 4), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, "v"), execute(new Step.Collect(A, "out", B), List.of("v"), Input.empty()));
        Assertions.assertEquals(new Outcome.Completed(SLOT, 3), execute(new Step.Accumulate(A, items -> items.size(), B), List.of(List.of(1, 2, 3)), Input.empty()));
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
        Assertions.assertEquals(Optional.of(new Outcome.Completed(SLOT, "x")), first.item());
        Assertions.assertTrue(first.hasNext());

        var second = Assertions.assertInstanceOf(Outcome.Generated.class, StepExecution.execute(step, SLOT, List.of(List.of("x", "y")), Input.empty(), Optional.of(first.generator())));
        Assertions.assertEquals(Optional.of(new Outcome.Completed(SLOT, "y")), second.item());
        Assertions.assertFalse(second.hasNext());
        Assertions.assertEquals(1, created.get());
    }

    @Test
    void testNewGeneratorWithNothingToGenerate()
    {
        var step = new Step.Generate(A, _ -> new Items<>(List.of().iterator()), Optional.empty(), 1);

        var outcome = Assertions.assertInstanceOf(Outcome.Generated.class, execute(step, List.of(), Input.empty()));

        Assertions.assertEquals(Optional.empty(), outcome.item());
        Assertions.assertFalse(outcome.hasNext());
    }

    /* The ReaderGenerator contract: the call that finds the end of input sets hasNext to false and interrupts */
    @Test
    void testInterruptedItemCarriesHasNext()
    {
        var step = new Step.Generate(A, _ -> new EndInterrupting(), Optional.empty(), 1);

        var outcome = Assertions.assertInstanceOf(Outcome.Generated.class, execute(step, List.of(), Input.empty()));

        Assertions.assertEquals(Optional.of(new Outcome.Interrupted(SLOT)), outcome.item());
        Assertions.assertFalse(outcome.hasNext());
    }

    @Test
    void testGeneratorFailures()
    {
        var boom = new IllegalStateException("boom");

        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(new Step.Generate(A, _ -> { throw boom; }, Optional.empty(), 1), List.of(), Input.empty()));
        Assertions.assertEquals(new Outcome.Failed(SLOT, boom), execute(new Step.Generate(A, _ -> new Failing(boom), Optional.empty(), 1), List.of(), Input.empty()));
    }

    private static Outcome execute(Step step, List<Object> inputs, Input input)
    {
        return StepExecution.execute(step, SLOT, inputs, input, Optional.empty());
    }

    private record Items<T>(Iterator<T> iterator) implements Generator<T>
    {
        @Override
        public boolean hasNext()
        {
            return this.iterator.hasNext();
        }

        @Override
        public T generate()
        {
            return this.iterator.next();
        }
    }

    /**
     * Has nothing to give, but only finds out by trying, as a reader at the end of its input does.
     */
    private static final class EndInterrupting implements Generator<String>
    {
        private boolean hasNext = true;

        @Override
        public boolean hasNext()
        {
            return this.hasNext;
        }

        @Override
        public String generate()
        {
            this.hasNext = false;
            throw interrupt();
        }
    }

    private record Failing(RuntimeException error) implements Generator<String>
    {
        @Override
        public boolean hasNext()
        {
            return true;
        }

        @Override
        public String generate()
        {
            throw this.error;
        }
    }
}
