package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Supplier;

/**
 * Runs a compiled flow on worker threads, as a {@link Scheduler} decides. The calling thread is the loop: it owns the
 * scheduler, the heap and the output. It reads each dispatched slot's inputs from the heap, hands the slot to the
 * executor, then takes the workers' reports one at a time: it records their values, then applies their events. Workers
 * only execute steps, and touch no run state.
 * <p>
 * Each run has its own scheduler, heap and reports, so one loop can run a flow several times at once, from several
 * threads.
 * <p>
 * On a failure, or when the calling thread is interrupted, the loop dispatches nothing more, interrupts the workers
 * still running, and takes every report left before it throws: a run returns once none of its actors runs.
 */
public final class ParallelLoop
{
    private final CompiledFlow flow;
    private final Map<NodeId, List<NodeId>> members = new HashMap<>();
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final Map<NodeId, Integer> accumulators = new HashMap<>();
    /* The steps read through Latest */
    private final Set<NodeId> latest = new HashSet<>();
    private final Supplier<Heap> heaps;

    /**
     * @param heaps creates each run's heap
     */
    public ParallelLoop(CompiledFlow flow, Supplier<Heap> heaps)
    {
        this.flow = Objects.requireNonNull(flow, "flow cannot be null");
        this.heaps = Objects.requireNonNull(heaps, "heaps cannot be null");
        Unit.segments(flow.order()).forEach(segment -> this.members.put(segment.generator(), segment.steps()));
        for (Step step : flow.steps().values())
        {
            if (step instanceof Step.Accumulate(_, _, var input))
                this.accumulators.merge(input, 1, Integer::sum);
            if (step instanceof Step.CombineLatest(_, _, _, var read))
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
     *                      again; if the run's store or a codec failed; if the run stalled; or if its state turned out
     *                      inconsistent.
     * @throws Error an actor's {@link Error}, as is: it wins over any exception
     */
    public void run(Input input, WriteableOutput output, Executor executor, OptionalInt maxConcurrency) throws RunException
    {
        try (var heap = this.heaps.get()) {
            new Run(input, output, executor, heap, new Scheduler(this.flow, maxConcurrency)).run();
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
        /* Each dispatch gets exactly one report: from its worker, or from the loop if it couldn't be submitted */
        private final BlockingQueue<Report> reports = new LinkedBlockingQueue<>();
        /* Dispatched slots whose report hasn't been taken */
        private final Map<Slot, Worker> inFlight = new HashMap<>();
        /* In the order they were taken */
        private final List<Failure> failures = new ArrayList<>();

        Run(Input input, WriteableOutput output, Executor executor, Heap heap, Scheduler scheduler)
        {
            this.input = input;
            this.output = output;
            this.executor = executor;
            this.heap = heap;
            this.scheduler = scheduler;
        }

        void run() throws RunException
        {
            boolean interrupted = false;
            try {
                this.handle(this.scheduler.start());
                this.dispatch();
                while (this.failures.isEmpty() && !this.inFlight.isEmpty())
                {
                    this.take(this.reports.take());
                    this.dispatch();
                }
            }
            catch (InterruptedException e) {
                interrupted = true;
                this.failures.add(new Failure("The run was interrupted", e));
            }
            catch (StorageFailure e) {
                this.failures.add(new Failure(e.getMessage(), e.getCause()));
            }
            /* The scheduler or the heap found the run inconsistent: it fails as if an actor had */
            catch (RuntimeException | Error e) {
                this.failures.add(new Failure("Internal error: " + e.getMessage(), e));
            }

            this.stop();
            if (interrupted)
                Thread.currentThread().interrupt();
            this.conclude();
        }

        /**
         * Hands every slot the scheduler allows to the executor, with its inputs read from the heap.
         */
        private void dispatch()
        {
            List<Worker> workers = this.scheduler.poll(Integer.MAX_VALUE).stream()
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

        private Worker worker(Command.Dispatch dispatch)
        {
            Slot slot = dispatch.slot();
            Step step = ParallelLoop.this.flow.steps().get(slot.step());
            return switch (step) {
                case Step.Generate _ -> {
                    var item = (Scope.Item) slot.scope();
                    var generator = this.heap.generator(item.generator(), item.parent());
                    /* The activation that creates the generator reads its input, once, in the scope its stream runs within */
                    yield new Worker(slot, step, generator.isPresent() ? List.of() : this.consume(step, item.parent()), generator);
                }
                case Step.Accumulate(_, _, var stream) -> {
                    NodeId generator = ParallelLoop.this.flow.generatorOf(stream).orElseThrow();
                    yield new Worker(slot, step, List.<Object>of(this.heap.consumeAll(stream, generator, slot.scope(), dispatch.items())), Optional.empty());
                }
                case Step.CombineLatest(_, _, _, var read) -> {
                    var inputs = this.consume(step, slot.scope());
                    inputs.add(this.heap.latest(read));
                    yield new Worker(slot, step, inputs, Optional.empty());
                }
                default -> new Worker(slot, step, this.consume(step, slot.scope()), Optional.empty());
            };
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
        private void take(Report report)
        {
            this.inFlight.remove(report.slot());
            report.failure().ifPresent(cause -> this.failures.add(new Failure(StepFailure.message(report.slot(), cause), cause)));

            var event = switch (report) {
                case Report.Ran(var outcome) -> {
                    this.record(outcome);
                    yield Event.of(outcome);
                }
                case Report.Threw(var slot, var cause) -> new Event.Aborted(slot, cause);
                case Report.Skipped(var slot) -> throw new IllegalStateException("the worker of " + slot + " skipped its step, but the run didn't stop");
            };
            this.handle(this.scheduler.apply(event));
        }

        private void record(Outcome outcome)
        {
            var flow = ParallelLoop.this.flow;
            switch (outcome) {
                case Outcome.Completed(var slot, var value) -> {
                    if (flow.steps().get(slot.step()) instanceof Step.Collect(_, var identifier, _))
                        this.output.set(identifier, value);
                    this.keep(slot, value);
                }
                case Outcome.Generated(var slot, var generator, var next) -> {
                    var scope = (Scope.Item) slot.scope();
                    this.heap.keepGenerator(scope.generator(), scope.parent(), generator);
                    if (next instanceof Next.Item<?>(var value))
                        this.keep(slot, value);
                }
                case Outcome.Interrupted _, Outcome.Failed _ -> {}
            }
        }

        private void keep(Slot slot, Object value)
        {
            int consumers = ParallelLoop.this.flow.consumersOf(slot.step());
            if (ParallelLoop.this.latest.contains(slot.step()))
                this.heap.pushLatest(slot, value, consumers);
            else
                this.heap.push(slot, value, consumers);
        }

        private void handle(List<Command> commands)
        {
            for (Command command : commands)
            {
                switch (command) {
                    case Command.ItemClosed(var item) -> {
                        /* Values left in the item are inputs of blocked steps: only its accumulators' reads are kept */
                        this.retain(new Slot(item.generator(), item));
                        for (NodeId step : ParallelLoop.this.members.get(item.generator()))
                            this.retain(new Slot(step, item));
                    }
                    case Command.StreamClosed(var generator, var parent) -> this.heap.dropGenerator(generator, parent);
                    case Command.Dispatch dispatch -> throw new IllegalStateException("dispatches are polled, not commanded: " + dispatch);
                }
            }
        }

        private void retain(Slot slot)
        {
            this.heap.retain(slot, ParallelLoop.this.accumulators.getOrDefault(slot.step(), 0));
        }

        /**
         * Interrupts the workers still running, then takes every report left, without being interruptible, keeping the
         * failures they carry. An interrupt that arrives meanwhile is set again on the way out.
         */
        private void stop()
        {
            this.inFlight.values().forEach(Worker::stop);

            boolean interrupted = false;
            while (!this.inFlight.isEmpty())
            {
                try {
                    var report = this.reports.take();
                    this.inFlight.remove(report.slot());
                    report.failure().ifPresent(cause -> this.failures.add(new Failure(StepFailure.message(report.slot(), cause), cause)));
                }
                catch (InterruptedException _) {
                    interrupted = true;
                }
            }
            if (interrupted)
                Thread.currentThread().interrupt();
        }

        /**
         * Throws the run's failure, if any: an {@link Error} wins, otherwise the first failure does, and the others are
         * suppressed. A run that didn't fail must have finished with only root values left.
         */
        private void conclude() throws RunException
        {
            if (!this.failures.isEmpty())
            {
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

            var status = this.scheduler.status();
            if (status == Scheduler.Status.STALLED)
                throw new RunException(this.scheduler.stall().orElseThrow());
            if (status != Scheduler.Status.FINISHED)
                throw new RunException("Internal error: the run ended " + status);
            if (this.heap.holdsItemValues())
                throw new RunException("Internal error: the run ended with values of stream items left");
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

    /**
     * What a worker posts about its dispatch.
     */
    private sealed interface Report
    {
        Slot slot();

        /**
         * @return the failure the report carries, if any
         */
        default Optional<Throwable> failure()
        {
            return switch (this) {
                case Ran(Outcome.Failed(_, var error)) -> Optional.of(error);
                case Ran _, Skipped _ -> Optional.empty();
                case Threw(_, var cause) -> Optional.of(cause);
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
    }

    /* A failure of the run, and how the run reports it */
    private record Failure(String message, Throwable cause) {}
}
