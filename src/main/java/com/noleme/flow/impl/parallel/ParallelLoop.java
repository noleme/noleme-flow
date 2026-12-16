package com.noleme.flow.impl.parallel;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.scheduler.Command;
import com.noleme.flow.impl.parallel.scheduler.Event;
import com.noleme.flow.impl.parallel.scheduler.Scheduler;
import com.noleme.flow.internal.compiler.Opening;
import com.noleme.flow.internal.execution.Closing;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Resources;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.heap.StorageFailure;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Runs a compiled flow on worker threads, as a {@link Scheduler} decides. The calling thread is the loop: it owns the
 * scheduler, the heap, the generators, what steps opened and the output. It reads each dispatched slot's inputs from the
 * heap, hands the slot to the executor, then takes the workers' reports one at a time: it records their values, then
 * applies their events. Workers only execute steps and close things, and touch no run state.
 * <p>
 * Each run has its own scheduler, heap and reports, so one loop can run a flow several times at once, from several
 * threads.
 * <p>
 * On a failure, or when the calling thread is interrupted, the loop dispatches nothing more, interrupts the workers
 * still running, and takes every report left before it throws: a run returns once none of its actors runs.
 * <p>
 * Closing a generator, or what a step opened, may block, so it runs on the executor too, counts against the cap, and is
 * never interrupted. The scheduler commands it, and the item or the stream is only over once it's done. A generator whose
 * items have callbacks left to run is the exception: it closes after them, and no step waits for that. Everything is closed
 * before a run returns.
 */
final class ParallelLoop
{
    private final CompiledFlow flow;
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final Map<NodeId, Integer> accumulators = new HashMap<>();
    /* The steps whose last value so far is read */
    private final Set<NodeId> latest = new HashSet<>();
    /* For each step whose value windows read, how many do */
    private final Map<NodeId, Integer> windows;
    private final Map<NodeId, Set<NodeId>> followers;
    /* The steps that open a resource */
    private final Set<NodeId> opens;
    private final Supplier<Heap> heaps;
    private final InstantSource clock;

    /**
     * @param heaps creates each run's heap
     */
    ParallelLoop(CompiledFlow flow, Supplier<Heap> heaps)
    {
        this(flow, heaps, InstantSource.system());
    }

    /**
     * @param heaps creates each run's heap
     * @param clock tells for how long a stream has been quiet
     */
    ParallelLoop(CompiledFlow flow, Supplier<Heap> heaps, InstantSource clock)
    {
        this.flow = Objects.requireNonNull(flow, "flow cannot be null");
        this.heaps = Objects.requireNonNull(heaps, "heaps cannot be null");
        this.clock = Objects.requireNonNull(clock, "clock cannot be null");
        this.windows = flow.windows();
        this.followers = flow.followers();
        this.opens = flow.steps().values().stream().filter(Opening::isDoneBy).map(Step::id).collect(Collectors.toUnmodifiableSet());
        Unit.segments(flow.order()).forEach(segment -> this.members.put(segment.generator(), segment.steps()));
        for (Step step : flow.steps().values())
        {
            if (step instanceof Step.Accumulate(_, _, var input))
                this.accumulators.merge(input, 1, Integer::sum);
            if (step instanceof Step.CombineSoFar(_, _, _, var read))
                this.latest.add(read);
        }
    }

    /**
     * Runs the flow once, and returns once none of its actors runs.
     *
     * @param executor runs one task per dispatched slot; the loop never shuts it down
     * @param maxConcurrency how many slots may run at once; empty for no cap
     * @throws RunException if an actor failed: the first failure's exception is the direct cause, and later failures are
     *                      suppressed. Also if the calling thread was interrupted, whose interrupt flag is then set
     *                      again; if an item's callback failed, or closing a generator did; if the run's store or a
     *                      codec failed; if the run stalled; or if its state turned out inconsistent.
     * @throws Error an actor's {@link Error}, as is: it wins over any exception
     */
    void run(Input input, WriteableOutput output, Executor executor, OptionalInt maxConcurrency) throws RunException
    {
        try (var heap = this.heaps.get()) {
            new Run(input, output, executor, heap, maxConcurrency).run();
        }
        /* The store failed as it was created or closed: during the run, it is one of the run's failures */
        catch (StorageFailure e) {
            throw new RunException(e.getMessage(), e.getCause());
        }
    }

    /**
     * The state of one run, owned by the thread that runs it, apart from the report queue its workers post to.
     */
    private final class Run
    {
        private final Input input;
        private final WriteableOutput output;
        private final Executor executor;
        private final Scheduler scheduler;
        private final Heap heap;
        private final Resources resources = new Resources();
        private final Generators generators;
        private final int maxConcurrency;
        /* Each dispatch gets exactly one report: from its worker, or from the loop if it couldn't be submitted */
        private final BlockingQueue<Report> reports = new LinkedBlockingQueue<>();
        /* Dispatched slots whose report hasn't been taken */
        private final Map<Slot, Worker> inFlight = new HashMap<>();
        /* What to close, and how much of it is being closed */
        private final Queue<Held> toClose = new ArrayDeque<>();
        private int closing;
        /* The items and streams that close once what they hold is closed, and those that don't have to wait for it */
        private final Set<Slot> awaited = new HashSet<>();
        private final Queue<Slot> released = new ArrayDeque<>();
        /* Whether the calling thread was interrupted: its flag is set again on the way out */
        private boolean interrupted;
        /* In the order they were taken */
        private final List<Failure> failures = new ArrayList<>();

        Run(Input input, WriteableOutput output, Executor executor, Heap heap, OptionalInt maxConcurrency)
        {
            this.input = input;
            this.output = output;
            this.executor = executor;
            this.heap = heap;
            this.scheduler = new Scheduler(ParallelLoop.this.flow, maxConcurrency, ParallelLoop.this.clock, this::holds);
            this.generators = new Generators(ParallelLoop.this.followers);
            this.maxConcurrency = maxConcurrency.orElse(Integer.MAX_VALUE);
        }

        void run() throws RunException
        {
            try {
                this.follow(this.scheduler.start());
                this.dispatch();
                while (this.failures.isEmpty() && (!this.inFlight.isEmpty() || this.closing > 0))
                {
                    this.take(this.reports.take());
                    this.dispatch();
                }
                if (this.failures.isEmpty())
                    this.finish();
            }
            catch (InterruptedException e) {
                this.interrupted = true;
                this.failures.add(new Failure("The run was interrupted", e));
            }
            catch (StepFailure | StorageFailure e) {
                this.failures.add(new Failure(e.getMessage(), e.getCause()));
            }
            /* The scheduler or the heap found the run inconsistent: it fails as if an actor had */
            catch (RuntimeException | Error e) {
                this.failures.add(new Failure("Internal error: " + e.getMessage(), e));
            }

            this.stop();
            this.closeAll();
            if (this.interrupted)
                Thread.currentThread().interrupt();
            this.conclude();
        }

        /**
         * Hands what there is to close, then every slot the scheduler allows, to the executor, each slot with its inputs
         * read from the heap.
         */
        private void dispatch()
        {
            this.dispatchClosings();
            List<Worker> workers = this.scheduler.poll(this.room()).stream()
                .map(this::worker)
                .toList()
            ;
            for (int i = 0; i < workers.size(); i++)
            {
                this.inFlight.put(workers.get(i).slot, workers.get(i));
                try {
                    this.executor.execute(workers.get(i));
                }
                /* Rejected: neither this slot nor the rest of the batch will reach a worker, so the loop reports them */
                catch (RuntimeException | Error e) {
                    for (Worker rejected : workers.subList(i, workers.size()))
                    {
                        this.inFlight.put(rejected.slot, rejected);
                        this.reports.add(new Report.Threw(rejected.slot, e));
                    }
                    return;
                }
            }
        }

        private void dispatchClosings()
        {
            for (var next = this.generators.nextClosing(); next.isPresent(); next = this.generators.nextClosing())
                this.toClose.add(new Held(next.get().slot(), List.of(next.get())));
            while (this.room() > 0 && !this.toClose.isEmpty())
            {
                var held = this.toClose.poll();
                this.closing++;
                Runnable task = () -> this.reports.add(close(held));
                try {
                    this.executor.execute(task);
                }
                /* Rejected: no worker will close it, and it still has to be */
                catch (RuntimeException | Error _) {
                    task.run();
                }
            }
        }

        private int room()
        {
            return this.maxConcurrency - this.inFlight.size() - this.closing;
        }

        private Worker worker(Command.Dispatch dispatch)
        {
            Slot slot = dispatch.slot();
            Step step = ParallelLoop.this.flow.steps().get(slot.step());
            if (step instanceof Step.Generate)
            {
                var item = (Scope.Item) slot.scope();
                var generator = this.generators.get(Generators.streamOf(item));
                /* The activation that creates the generator reads its input, once, in the scope its stream runs within */
                return new Worker(slot, step, generator.isPresent() ? List.of() : this.consume(step, item.parent()), generator);
            }
            return new Worker(slot, step, this.inputs(step, slot.scope(), dispatch.reads()), Optional.empty());
        }

        private List<Object> inputs(Step step, Scope scope, Command.Reads reads)
        {
            return switch (reads) {
                case Command.Reads.Items(var count) -> {
                    NodeId input = step.inputs().getFirst();
                    yield List.of(this.heap.consumeAll(input, ParallelLoop.this.flow.generatorOf(input).orElseThrow(), scope, count));
                }
                case Command.Reads.Pair(var left, var right) -> Arrays.asList(this.readOnce(left), this.readOnce(right));
                case Command.Reads.Window(var start, var values) -> List.of(start, values.stream().map(this::readOnce).toList());
                case Command.Reads.Latest(var value) -> {
                    value.ifPresent(latest -> this.generators.read((Scope.Item) scope, (Scope.Item) latest.scope()));
                    var inputs = this.consume(step, scope);
                    inputs.add(value.map(this.heap::held));
                    yield inputs;
                }
                case Command.Reads.Nothing _ -> {
                    var inputs = this.consume(step, scope);
                    if (step instanceof Step.CombineSoFar(_, _, _, var read))
                        inputs.add(this.heap.latest(read));
                    yield inputs;
                }
            };
        }

        /**
         * Reads a value that the reader has held, and lets go of it.
         */
        private Object readOnce(Slot slot)
        {
            Object value = this.heap.held(slot);
            this.heap.letGo(slot);
            return value;
        }

        private List<Object> consume(Step step, Scope scope)
        {
            List<Object> inputs = new ArrayList<>();
            for (NodeId input : step.inputs())
                inputs.add(this.heap.consume(input, scope));
            return inputs;
        }

        /**
         * Records a report's values, then applies its event: a slot's value is in the heap before any slot that reads it
         * can be dispatched.
         */
        private void take(Report report) throws StepFailure
        {
            this.receive(report);
            switch (report) {
                case Report.Ran(var outcome) -> {
                    this.record(outcome);
                    this.follow(this.scheduler.apply(Event.of(outcome, ParallelLoop.this.flow.steps().get(outcome.slot().step()))));
                }
                case Report.Threw(var slot, var cause) -> this.follow(this.scheduler.apply(new Event.Aborted(slot, cause)));
                case Report.Skipped(var slot) -> throw new IllegalStateException("the worker of " + slot + " skipped its step, but the run didn't stop");
                case Report.Closed(var holder, _) -> {
                    if (this.awaited.remove(holder))
                        this.follow(this.scheduler.apply(new Event.Closed(holder)));
                }
            }
        }

        /**
         * What any report changes, even once the run stopped: what runs, the run's failures, and what there is to close.
         */
        private void receive(Report report)
        {
            if (report instanceof Report.Closed)
                this.closing--;
            else
                this.inFlight.remove(report.slot());
            this.failures.addAll(report.failures());
            if (report instanceof Report.Ran(Outcome.Generated(var slot, var generator, _)))
                this.generators.created(Generators.streamOf((Scope.Item) slot.scope()), generator);
            if (report instanceof Report.Ran(Outcome.Completed(var slot, var value)) && ParallelLoop.this.opens.contains(slot.step()))
                this.resources.opened(slot, value);
        }

        private void record(Outcome outcome) throws StepFailure
        {
            var flow = ParallelLoop.this.flow;
            switch (outcome) {
                case Outcome.Completed(var slot, var value) -> {
                    if (flow.steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                        this.output.set(identifier, value);
                    this.keep(slot, value);
                }
                case Outcome.Generated(var slot, _, var next) -> {
                    if (next instanceof Next.Item<?>(var value, var onDone))
                    {
                        onDone.ifPresent(callback -> this.generators.generated((Scope.Item) slot.scope(), callback));
                        this.keep(slot, value);
                    }
                }
                case Outcome.Timed(var slot, var value, _) -> this.keep(slot, value);
                case Outcome.Interrupted _, Outcome.Failed _ -> {}
            }
        }

        private void keep(Slot slot, Object value) throws StepFailure
        {
            int consumers = ParallelLoop.this.flow.consumersOf(slot.step()) + ParallelLoop.this.windows.getOrDefault(slot.step(), 0);
            if (ParallelLoop.this.latest.contains(slot.step()))
            {
                this.generators.keep((Scope.Item) slot.scope());
                var outdated = this.heap.pushLatest(slot, value, consumers);
                if (outdated.isPresent())
                    this.generators.letGo((Scope.Item) outdated.get().scope());
            }
            else if (ParallelLoop.this.opens.contains(slot.step()))
                this.heap.pushOpened(slot, value, consumers);
            else
                this.heap.push(slot, value, consumers);
        }

        /**
         * Does what the scheduler commands, then what follows from the items and streams that had nothing to wait for.
         */
        private void follow(List<Command> commands) throws StepFailure
        {
            this.handle(commands);
            while (!this.released.isEmpty())
                this.handle(this.scheduler.apply(new Event.Closed(this.released.poll())));
        }

        private void handle(List<Command> commands) throws StepFailure
        {
            for (Command command : commands)
            {
                switch (command) {
                    case Command.ItemClosed(var item) -> {
                        /* Values left in the item are inputs of blocked steps: only its accumulators' reads are kept */
                        boolean accumulated = this.retain(new Slot(item.generator(), item));
                        for (NodeId step : ParallelLoop.this.members.get(item.generator()))
                            accumulated |= this.retain(new Slot(step, item));
                        this.generators.itemClosed(item, accumulated);
                    }
                    case Command.Close(var holder) -> this.closeHeldBy(holder);
                    case Command.StreamClosed(var generator, var parent) -> this.generators.streamClosed(new Slot(generator, parent));
                    case Command.ItemDerived(var item, var sources) -> {
                        sources.forEach(this.heap::share);
                        this.generators.derived(item, sources.stream().map(source -> (Scope.Item) source.scope()).toList());
                    }
                    case Command.ItemAbandoned(var item) -> this.generators.keep(item);
                    case Command.ValueHeld(var value, var windows) -> {
                        for (int i = 0; i < windows; i++)
                        {
                            this.heap.hold(value);
                            this.generators.keep((Scope.Item) value.scope());
                        }
                    }
                    case Command.ValueReleased(var value, var isDone) -> {
                        this.heap.letGo(value);
                        if (isDone)
                            this.generators.letGo((Scope.Item) value.scope());
                    }
                    case Command.Dispatch dispatch -> throw new IllegalStateException("dispatches are polled, not commanded: " + dispatch);
                }
            }
        }

        /**
         * @param holder as {@link Command.Close} gives it
         */
        private boolean holds(Slot holder)
        {
            var item = holder.item();
            return item.isPresent() ? this.resources.isOpenIn(item.get()) : this.generators.get(holder).filter(AutoCloseable.class::isInstance).isPresent();
        }

        private void closeHeldBy(Slot holder)
        {
            var item = holder.item();
            if (item.isPresent())
                this.toClose.add(new Held(holder, this.resources.closedWith(item.get())));
            else
                this.generators.streamClosed(holder);

            /* A generator closes after the callbacks of its items: its stream doesn't wait for those left to run */
            if (item.isEmpty() && this.generators.get(holder).isPresent())
                this.released.add(holder);
            else
                this.awaited.add(holder);
        }

        private boolean retain(Slot slot)
        {
            return this.heap.retain(slot, ParallelLoop.this.accumulators.getOrDefault(slot.step(), 0));
        }

        /**
         * Once nothing runs and nothing failed: the run must have finished with only root values left, and is then done.
         */
        private void finish() throws StepFailure
        {
            var stall = this.scheduler.stall();
            if (stall.isPresent())
            {
                this.failures.add(new Failure(stall.get(), new IllegalStateException(stall.get())));
                return;
            }
            if (this.scheduler.status() != Scheduler.Status.FINISHED)
                throw new IllegalStateException("the run ended " + this.scheduler.status());
            if (this.heap.holdsItemValues())
                throw new IllegalStateException("the run ended with values of stream items left");
            this.generators.runDone();
        }

        /**
         * Interrupts the workers still running, then takes every report left, keeping the failures they carry.
         */
        private void stop()
        {
            this.inFlight.values().forEach(Worker::stop);
            while (!this.inFlight.isEmpty())
                this.receive(this.await());
        }

        /**
         * Closes every generator left, then what steps opened, however the run ended, and waits for it.
         */
        private void closeAll()
        {
            this.generators.runEnded();
            this.awaitClosings();

            var left = this.resources.closedWithRun();
            if (!left.isEmpty())
                this.toClose.add(new Held(left.getFirst().slot(), left));
            this.awaitClosings();
        }

        private void awaitClosings()
        {
            this.dispatchClosings();
            while (this.closing > 0)
            {
                this.receive(this.await());
                this.dispatchClosings();
            }
        }

        /**
         * Waits for a report without being interruptible: an interrupt that arrives meanwhile is set again on the way out.
         */
        private Report await()
        {
            while (true)
            {
                try {
                    return this.reports.take();
                }
                catch (InterruptedException _) {
                    this.interrupted = true;
                }
            }
        }

        /**
         * Throws the run's failure, if any: an {@link Error} wins, otherwise the first failure does, and the others are
         * suppressed.
         */
        private void conclude() throws RunException
        {
            if (this.failures.isEmpty())
                return;

            var first = this.failures.stream()
                .filter(f -> f.cause() instanceof Error)
                .findFirst()
                .orElse(this.failures.getFirst())
            ;
            Throwable thrown = first.cause() instanceof Error error ? error : new RunException(first.message(), first.cause());
            /* The same exception can fail several slots */
            Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
            seen.add(first.cause());
            for (Failure failure : this.failures)
            {
                if (seen.add(failure.cause()))
                    thrown.addSuppressed(failure.cause());
            }
            if (thrown instanceof Error error)
                throw error;
            throw (RunException) thrown;
        }

        /**
         * Runs one dispatched slot on a worker thread, and posts exactly one report for it, whatever happens.
         */
        private final class Worker implements Runnable
        {
            private final Slot slot;
            private final Step step;
            private final List<Object> inputs;
            private final Optional<Generator<?>> generator;
            /* Guarded by this, which is never held while the step runs: the thread running the step, while it does */
            private Thread thread;
            private boolean stopped;
            private boolean interrupted;

            Worker(Slot slot, Step step, List<Object> inputs, Optional<Generator<?>> generator)
            {
                this.slot = slot;
                this.step = step;
                this.inputs = inputs;
                this.generator = generator;
            }

            @Override
            public void run()
            {
                Report report = new Report.Skipped(this.slot);
                try {
                    if (this.begin())
                        report = new Report.Ran(StepExecution.execute(this.step, this.slot, this.inputs, Run.this.input, this.generator));
                }
                catch (Throwable e) {
                    report = new Report.Threw(this.slot, e);
                }
                finally {
                    this.end();
                    Run.this.reports.add(report);
                }
            }

            /**
             * Interrupts the step if it runs, and keeps it from running if it hasn't begun.
             */
            synchronized void stop()
            {
                this.stopped = true;
                if (this.thread != null)
                {
                    this.thread.interrupt();
                    this.interrupted = true;
                }
            }

            private synchronized boolean begin()
            {
                if (this.stopped)
                    return false;
                this.thread = Thread.currentThread();
                return true;
            }

            private synchronized void end()
            {
                this.thread = null;
                /* The interrupt was meant for this step, not for the next task of a pooled thread */
                if (this.interrupted)
                    Thread.interrupted();
            }
        }
    }

    private static Report.Closed close(Held held)
    {
        try {
            Closing.runAll(held.closings());
            return new Report.Closed(held.holder(), List.of());
        }
        catch (StepFailure | Error e) {
            var failures = Stream.concat(Stream.of(e), Arrays.stream(e.getSuppressed()))
                .map(failure -> failure instanceof StepFailure
                    ? new Failure(failure.getMessage(), failure.getCause())
                    : new Failure(StepFailure.message(held.holder(), failure), failure)
                )
                .toList()
            ;
            return new Report.Closed(held.holder(), failures);
        }
    }

    /**
     * What a worker posts about its dispatch.
     */
    private sealed interface Report
    {
        Slot slot();

        default List<Failure> failures()
        {
            return switch (this) {
                case Ran(Outcome.Failed(var slot, var error)) -> List.of(new Failure(StepFailure.message(slot, error), error));
                case Ran _, Skipped _ -> List.of();
                case Threw(var slot, var cause) -> List.of(new Failure(StepFailure.message(slot, cause), cause));
                case Closed(_, var failures) -> failures;
            };
        }

        /* The step ran, and ended with this outcome */
        record Ran(Outcome outcome) implements Report
        {
            @Override
            public Slot slot()
            {
                return this.outcome.slot();
            }
        }

        /* What escaped the step, such as an actor's Error, or why the dispatch never reached a worker */
        record Threw(Slot slot, Throwable cause) implements Report {}

        /* The run stopped before the worker began */
        record Skipped(Slot slot) implements Report {}

        /* What an item, a stream or the run held was closed, and what that threw */
        record Closed(Slot slot, List<Failure> failures) implements Report {}
    }

    /* What to close, one after the other, and the slot that stands for the item or the stream that holds it */
    private record Held(Slot holder, List<Closing> closings) {}

    /* A failure of the run, and how the run reports it */
    private record Failure(String message, Throwable cause) {}
}
