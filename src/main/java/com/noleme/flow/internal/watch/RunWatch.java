package com.noleme.flow.internal.watch;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.definition.Folding;
import com.noleme.flow.internal.definition.Marker;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.OnError;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.listener.FlowEvent;
import com.noleme.flow.listener.FlowListener;
import com.noleme.flow.listener.FlowRun;
import com.noleme.flow.listener.FlowStep;
import com.noleme.flow.listener.StepState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Measures one run, and tells its listener.
 */
public final class RunWatch implements Watch, FlowRun
{
    private final UUID uid = UUID.randomUUID();
    private final FlowListener listener;
    private final Map<NodeId, StepWatch> byId = new HashMap<>();
    /* In the order of the flow. Steps that a listener can't tell apart are one */
    private final Map<FlowStep, StepWatch> byStep = new LinkedHashMap<>();
    private final long started = System.nanoTime();
    private final AtomicBoolean hasFailed = new AtomicBoolean();

    /* The listener's, which is what a log's configuration names */
    private static final Logger logger = LoggerFactory.getLogger(FlowListener.class);

    private RunWatch(Map<NodeId, FlowStep> steps, FlowListener listener)
    {
        this.listener = listener;
        steps.forEach((id, step) -> this.byId.put(id, this.byStep.computeIfAbsent(step, StepWatch::new)));
    }

    /**
     * @return what creates the watch of each run, which tells its start
     */
    public static Supplier<Watch> factory(CompiledFlow flow, Optional<FlowListener> listener)
    {
        if (listener.isEmpty())
            return () -> Watch.NONE;

        var steps = stepsOf(flow);
        return () -> {
            var watch = new RunWatch(steps, listener.get());
            watch.tell(new FlowEvent.RunStarted(watch));
            return watch;
        };
    }

    private static Map<NodeId, FlowStep> stepsOf(CompiledFlow flow)
    {
        Map<NodeId, FlowStep> steps = new LinkedHashMap<>();
        flow.ranks().entrySet().stream()
            .sorted(Map.Entry.comparingByValue((a, b) -> Integer.compare(a.rank(), b.rank())))
            .map(Map.Entry::getKey)
            .forEach(id -> steps.put(id, new FlowStep(id.tag(), id.label(), kind(flow.steps().get(id)), flow.times().containsKey(id))))
        ;
        return steps;
    }

    private static FlowStep.Kind kind(Step step)
    {
        if (step instanceof Step.Generate)
            return FlowStep.Kind.GENERATOR;
        return step.startsStream() ? FlowStep.Kind.WINDOW : FlowStep.Kind.STEP;
    }

    @Override
    public Outcome execute(
        Step step,
        Slot slot,
        List<Object> inputs,
        Input input,
        Optional<Generator<?>> generator,
        RunSignal signal,
        Optional<OnError> onError,
        OptionalLong readyAt,
        BooleanSupplier isStopped
    )
    {
        if (!runsAnActor(step, inputs))
            return Watch.super.execute(step, slot, inputs, input, generator, signal, onError, readyAt, isStopped);

        long begun = System.nanoTime();
        try {
            var outcome = Watch.super.execute(step, slot, inputs, input, generator, signal, onError, readyAt, isStopped);
            if (!isStart(step, inputs) || outcome instanceof Outcome.Failed)
                this.ran(step, begun, readyAt, ending(outcome), error(outcome));
            return outcome;
        }
        catch (Throwable e) {
            this.ran(step, begun, readyAt, FlowEvent.Ending.FAILED, Optional.of(e));
            throw e;
        }
    }

    private static boolean runsAnActor(Step step, List<Object> inputs)
    {
        return switch (step) {
            case Step.ReadInput _, Step.Collect _ -> false;
            case Step.Transform(_, Object actor, _) -> !(actor instanceof Marker<?>);
            /* Its fallback is one, which only runs for want of an input */
            case Step.FirstOf(_, _, var fallback) -> inputs.isEmpty() && fallback.isPresent();
            default -> true;
        };
    }

    /**
     * @return whether the step only makes what an accumulation adds its items to, which isn't one of them
     */
    private static boolean isStart(Step step, List<Object> inputs)
    {
        return step instanceof Step.Accumulate(_, Folding<?, ?> _, _) && inputs.isEmpty();
    }

    private void ran(Step step, long begun, OptionalLong readyAt, FlowEvent.Ending ending, Optional<Throwable> error)
    {
        var took = Duration.ofNanos(System.nanoTime() - begun);
        Optional<Duration> waited = readyAt.isPresent() ? Optional.of(Duration.ofNanos(Math.max(0, begun - readyAt.getAsLong()))) : Optional.empty();
        this.tell(new FlowEvent.StepRan(this, this.byId.get(step.id()).step(), waited, took, ending, error));
    }

    private static FlowEvent.Ending ending(Outcome outcome)
    {
        return switch (outcome) {
            case Outcome.Completed _, Outcome.Folded _, Outcome.Timed _ -> FlowEvent.Ending.COMPLETED;
            case Outcome.Interrupted _, Outcome.Caught _ -> FlowEvent.Ending.INTERRUPTED;
            case Outcome.Failed _ -> FlowEvent.Ending.FAILED;
            case Outcome.Generated(_, _, var next, _) -> switch (next) {
                case Next.Item<?> _ -> FlowEvent.Ending.COMPLETED;
                case Next.Skip<?> _ -> FlowEvent.Ending.INTERRUPTED;
                case Next.Stop<?> _, Next.Restart<?> _, Next.End<?> _ -> FlowEvent.Ending.ENDED;
            };
        };
    }

    private static Optional<Throwable> error(Outcome outcome)
    {
        return switch (outcome) {
            case Outcome.Failed(_, var error) -> Optional.of(error);
            case Outcome.Interrupted(_, var absorbed) -> absorbed;
            case Outcome.Caught(_, _, var letter) -> Optional.of(letter.cause());
            case Outcome.Completed _, Outcome.Folded _, Outcome.Timed _, Outcome.Generated _ -> Optional.empty();
        };
    }

    private void tell(FlowEvent event)
    {
        try {
            this.listener.on(event);
        }
        /* An error too: a listener built against another version of its library is no reason to fail a run */
        catch (Throwable e) {
            if (!this.hasFailed.getAndSet(true))
                logger.warn("The listener of the run failed, which the run ignores. It may fail again: this is told once per run", e);
        }
    }

    @Override
    public long now()
    {
        return System.nanoTime();
    }

    @Override
    public void itemOpened(NodeId stream)
    {
        this.byId.get(stream).open(1);
    }

    @Override
    public void itemClosed(NodeId stream)
    {
        this.byId.get(stream).open(-1);
    }

    @Override
    public void itemWaits(NodeId stream)
    {
        this.byId.get(stream).waiting(1);
    }

    @Override
    public void itemGoesOn(NodeId stream)
    {
        this.byId.get(stream).waiting(-1);
    }

    @Override
    public void valueKept(NodeId step)
    {
        this.byId.get(step).keep(1);
    }

    @Override
    public void valueGone(NodeId step)
    {
        this.byId.get(step).keep(-1);
    }

    @Override
    public void reached(NodeId stream, Instant watermark)
    {
        this.byId.get(stream).reached(stream, watermark);
    }

    @Override
    public void over(NodeId stream)
    {
        this.byId.get(stream).over(stream);
    }

    @Override
    public void missed(NodeId step, FlowEvent.Reason reason)
    {
        this.tell(new FlowEvent.ItemMissed(this, this.byId.get(step).step(), reason));
    }

    @Override
    public void ended(Optional<Throwable> error)
    {
        this.tell(new FlowEvent.RunEnded(this, Duration.ofNanos(System.nanoTime() - this.started), error));
    }

    @Override
    public UUID uid()
    {
        return this.uid;
    }

    @Override
    public Set<FlowStep> steps()
    {
        return Collections.unmodifiableSet(this.byStep.keySet());
    }

    @Override
    public StepState state(FlowStep step)
    {
        var watch = this.byStep.get(step);
        if (watch == null)
            throw new IllegalArgumentException("the run has no step " + step);
        return watch.state();
    }
}
