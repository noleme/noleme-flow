package com.noleme.flow.internal.execution;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.extractor.ExtractionException;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.interruption.InterruptionException;
import com.noleme.flow.io.input.Input;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.function.BooleanSupplier;

/**
 * Executes one step in one slot, given everything it needs. It never touches runtime state, so any runtime can call it
 * from any thread.
 */
public final class StepExecution
{
    private static final Logger logger = LoggerFactory.getLogger(StepExecution.class);

    private StepExecution() {}

    public static Outcome execute(Step step, Slot slot, List<Object> inputs, Input input, Optional<Generator<?>> generator)
    {
        return execute(step, slot, inputs, input, generator, new RunSignal());
    }

    /**
     * Total: every step kind, and every way its actor can end, maps to an outcome. An actor's {@link Error} isn't caught,
     * and propagates as is.
     *
     * @param inputs the values of the step's inputs, in the order of {@link Step#inputs()}; for an accumulator, the
     *               collection of its stream's items, after the window's start for a {@link Step.AccumulateWindow}; for a
     *               {@link Step.CombineSoFar} or a {@link Step.CombineWithin}, its input's value, then what it reads
     *               of the other stream; for a {@link Step.FirstOf}, only those that there are; for a {@link Folding}, what it
     *               has added up and one more item, or nothing to make what it starts with
     * @param input the run's input, read by {@link Step.ReadInput}
     * @param generator for a {@link Step.Generate}, the generator a previous activation created, if any
     * @param signal notifies the generator, before it's asked for its next item, if the run has to end
     */
    public static Outcome execute(Step step, Slot slot, List<Object> inputs, Input input, Optional<Generator<?>> generator, RunSignal signal)
    {
        try {
            return switch (step) {
                case Step.ReadInput(_, var key) -> input.has(key)
                    ? new Outcome.Completed(slot, input.get(key))
                    : new Outcome.Failed(slot, new ExtractionException("No input was provided for key " + key + ", expected by node " + step.id()))
                ;
                case Step.Extract(_, var actor) -> new Outcome.Completed(slot, actor.extract());
                case Step.Transform(_, var actor, _) -> new Outcome.Completed(slot, actor.transform(inputs.getFirst()));
                case Step.Combine(_, var actor, _, _) -> new Outcome.Completed(slot, actor.transform(inputs.get(0), inputs.get(1)));
                case Step.FirstOf(_, _, var fallback) -> {
                    if (inputs.isEmpty() && fallback.isEmpty())
                        yield new Outcome.Interrupted(slot);
                    yield new Outcome.Completed(slot, inputs.isEmpty() ? fallback.get().extract() : inputs.getFirst());
                }
                case Step.CombineSoFar(_, var actor, _, _) -> new Outcome.Completed(slot, actor.transform(inputs.get(0), inputs.get(1)));
                case Step.CombineWithin(_, var actor, _, _, _, _) -> new Outcome.Completed(slot, actor.transform(inputs.get(0), inputs.get(1)));
                case Step.Match(_, var actor, _, _, _, _) -> new Outcome.Completed(slot, actor.transform(inputs.get(0), inputs.get(1)));
                case Step.AccumulateWindow(_, var actor, _, _) -> new Outcome.Completed(slot, actor.transform(inputs.get(0), inputs.get(1)));
                case Step.ItemTime(_, var actor, _, _) -> new Outcome.Timed(slot, inputs.getFirst(), time(step, actor.transform(inputs.getFirst())));
                case Step.ItemKey(_, var actor, _) -> new Outcome.Completed(slot, comparable(actor.transform(inputs.getFirst())));
                case Step.Load(_, var actor, _) -> {
                    actor.load(inputs.getFirst());
                    yield new Outcome.Completed(slot, null);
                }
                case Step.Collect _ -> new Outcome.Completed(slot, inputs.getFirst());
                case Step.Accumulate(_, Folding<Object, Object> folding, _) -> new Outcome.Completed(slot, inputs.isEmpty() ? folding.start() : folding.add().transform(inputs.get(0), inputs.get(1)));
                case Step.Accumulate(_, var actor, _) -> new Outcome.Completed(slot, actor.accumulate(items(inputs.getFirst())));
                case Step.Generate generate -> generate(generate, slot, inputs, generator, signal);
                case Step.Caught _ -> throw new IllegalStateException("The first step of an error branch is never executed: " + slot);
            };
        }
        catch (InterruptionException _) {
            return new Outcome.Interrupted(slot);
        }
        catch (Exception e) {
            return new Outcome.Failed(slot, e);
        }
    }

    /**
     * Handles the failure of a step if it isn't fatal: the failure is given to the error branch that handles it or to the loader of
     * {@code nonFatal(…)}, and the step ends as interrupted. This has to be called on the thread that ran the step, as a part of
     * this step, since conditions and loaders may take a while.
     *
     * @param inputs the values the step was given
     * @param onError how the failures of the step are handled, empty if they are all fatal
     * @param isStopped whether the step was asked to stop: it may have caught the interrupt, and thrown another exception instead
     * @return the outcome once the failure is handled; any other outcome is returned as is
     */
    public static Outcome absorb(Outcome outcome, Step step, List<Object> inputs, Optional<OnError> onError, BooleanSupplier isStopped)
    {
        if (!(outcome instanceof Outcome.Failed(var slot, var error)) || onError.isEmpty())
            return outcome;
        /* The run is being stopped, which isn't a failure of the step */
        if (error instanceof InterruptedException || Thread.currentThread().isInterrupted() || isStopped.getAsBoolean())
            return outcome;

        var letters = onError.get().letters();
        var letter = new DeadLetter<>(given(step, inputs), error);
        try {
            var branch = onError.get().branchOf(letter);
            if (branch.isEmpty() && letters.isEmpty())
                return outcome;
            logger.debug("{} failed, which isn't fatal", step.id(), error);
            if (branch.isPresent())
                return new Outcome.Caught(slot, branch.get(), letter);
            letters.get().load(letter);
        }
        catch (InterruptionException _) {
            /* What follows is skipped anyway */
        }
        catch (Exception e) {
            if (e != error)
                e.addSuppressed(error);
            return new Outcome.Failed(slot, e);
        }
        return new Outcome.Interrupted(slot, Optional.of(error));
    }

    private static Object given(Step step, List<Object> inputs)
    {
        /* The first one is the start of the window */
        if (step instanceof Step.AccumulateWindow)
            return inputs.get(1);
        return inputs.isEmpty() ? null : inputs.getFirst();
    }

    /**
     * The first activation creates the generator, so that a supplier failure is an outcome like any other, and a
     * supplier that interrupts yields an empty stream. Then one call to {@code next()}.
     */
    private static Outcome generate(Step.Generate step, Slot slot, List<Object> inputs, Optional<Generator<?>> existing, RunSignal signal) throws Exception
    {
        /* A generator without an upstream gets a null input, as its supplier ignores it */
        Generator<?> generator = existing.isPresent() ? existing.get() : step.supplier().transform(inputs.isEmpty() ? null : inputs.getFirst());

        try {
            signal.tell(generator);
            var next = generator.next();
            if (next == null)
                throw new IllegalStateException("The generator of " + step.id() + " returned null from next(): it returns Next.end() to end its stream");
            if (next instanceof Next.Restart<?> && !(generator instanceof Rewindable))
                throw new IllegalStateException("The generator of " + step.id() + " returned Next.restart(), and can't give again what isn't done: it isn't Rewindable");
            return new Outcome.Generated(slot, generator, next, lane(step, next));
        }
        /* The items already generated go on */
        catch (InterruptionException _) {
            return new Outcome.Generated(slot, generator, Next.stop());
        }
        catch (Exception | Error e) {
            /* A failure doesn't carry the generator: nobody else knows about one created here */
            if (existing.isEmpty() && generator instanceof AutoCloseable closeable)
                closeAfter(e, new Closing(slot, closeable));
            throw e;
        }
    }

    private static Optional<Object> lane(Step.Generate step, Next<?> next) throws Exception
    {
        if (step.lane().isEmpty() || !(next instanceof Next.Item<?>(var value, _)))
            return Optional.empty();
        try {
            return Optional.ofNullable(comparable(step.lane().get().transform(value)));
        }
        /* As a generator, it would end the stream */
        catch (InterruptionException e) {
            throw new IllegalStateException("The key that orders the items of " + step.id() + " can't interrupt: an item without one has null", e);
        }
    }

    /**
     * An array only equals itself: with the bytes of a record as a key, a window would find nothing, and items would run in any order,
     * without a word.
     */
    private static Object comparable(Object key)
    {
        if (key != null && key.getClass().isArray())
            throw new IllegalArgumentException("The key of an item can't be an array (" + key.getClass().getSimpleName() + "), which only equals itself: make it a String, or a List");
        return key;
    }

    private static Instant time(Step step, Object time)
    {
        if (time == null)
            throw new IllegalStateException("The time of an item can't be null: " + step.id() + " interrupts to leave one out");
        return (Instant) time;
    }

    private static void closeAfter(Throwable failure, Closing closing)
    {
        try {
            closing.run();
        }
        catch (StepFailure e) {
            /* A reader that broke may keep on throwing what broke it */
            if (e.getCause() != failure)
                failure.addSuppressed(e.getCause());
        }
    }

    @SuppressWarnings("unchecked")
    private static Collection<Object> items(Object value)
    {
        return (Collection<Object>) value;
    }
}
