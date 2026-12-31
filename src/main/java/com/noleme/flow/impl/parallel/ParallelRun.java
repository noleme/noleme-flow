package com.noleme.flow.impl.parallel;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.scheduler.Command;
import com.noleme.flow.impl.parallel.scheduler.Event;
import com.noleme.flow.impl.parallel.scheduler.Scheduler;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Resources;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.heap.StorageFailure;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

/**
 * One run of a flow, as {@link ParallelLoop} describes. Its state is owned by the thread that creates and runs it, apart from
 * the reports that its workers post.
 */
final class ParallelRun
{
    private final ValueUses uses;
    private final Input input;
    private final Executor executor;
    private final Scheduler scheduler;
    private final Heap heap;
    private final RunValues values;
    private final Resources resources;
    private final Generators generators;
    private final Closings closings;
    private final int maxConcurrency;
    /* One from each worker that has begun, and one for each closing */
    private final Reports reports = new Reports();
    /* Dispatched slots whose report hasn't been taken */
    private final Map<Slot, Worker> inFlight = new HashMap<>();
    /* Whether the calling thread was interrupted: its flag is set again on the way out */
    private boolean interrupted;
    private final Failures failures = new Failures();
    private final Watch watch;
    private final RunSignal signal;
    private boolean isEnding;

    /**
     * @param maxConcurrency how many slots may run at once; empty for no cap
     */
    ParallelRun(
        ValueUses uses,
        Input input,
        WriteableOutput output,
        Executor executor,
        Heap heap,
        Generators generators,
        OptionalInt maxConcurrency,
        InstantSource clock,
        Watch watch,
        RunSignal signal
    )
    {
        this.watch = watch;
        this.signal = signal;
        this.resources = new Resources(signal);
        this.uses = uses;
        this.input = input;
        this.executor = executor;
        this.scheduler = new Scheduler(uses.flow(), clock, this::holds, watch);
        this.heap = heap;
        this.values = new RunValues(uses, heap, generators, output);
        this.generators = generators;
        this.closings = new Closings(executor, this.reports, watch);
        this.maxConcurrency = maxConcurrency.orElse(Integer.MAX_VALUE);
    }

    void run() throws RunException
    {
        try {
            this.scheduler.at(this.watch.now());
            this.follow(this.scheduler.start());
            this.dispatch();
            while (this.failures.isEmpty() && (!this.inFlight.isEmpty() || this.closings.running() > 0))
            {
                /* The thread's interrupt flag isn't enough: an onDone callback that ran on this thread may have cleared the flag */
                if (this.signal.isInterrupted())
                    throw new InterruptedException();
                var report = this.nextReport();
                if (report.isPresent())
                    this.take(report.get());
                else if (this.isExecutorOver())
                    this.failures.add(new Failure("The executor was shut down before the run was over", new RejectedExecutionException("the executor was shut down")));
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
            /* First, as a failure takes some memory, and there may be none left */
            this.values.abandon();
            this.failures.add(new Failure("Internal error: " + StepFailure.messageOf(e), e));
        }

        this.stop();
        this.closeAll();
        if (this.interrupted)
            Thread.currentThread().interrupt();
        this.failures.throwFirst();
    }

    /**
     * Hands what there is to close, then every slot the scheduler allows, to the executor, each slot with its inputs
     * read from the heap. Nothing goes out once the run failed.
     */
    private void dispatch() throws StepFailure
    {
        if (!this.failures.isEmpty())
            return;

        /* Calling end() doesn't wake this loop up, and doesn't need to: slots are only left to dispatch when the concurrency cap
           is reached, and the loop comes back here as soon as one of the running slots reports */
        if (this.signal.isEnding() && !this.isEnding)
        {
            this.isEnding = true;
            this.follow(this.scheduler.end());
        }
        this.dispatchClosings();
        List<Worker> workers = this.scheduler.poll(this.room()).stream()
            .map(this::worker)
            .toList()
        ;
        for (Worker worker : workers)
        {
            this.inFlight.put(worker.slot(), worker);
            try {
                this.executor.execute(worker);
            }
            /* It may have kept the worker all the same, which stays in flight until the run stops it */
            catch (RuntimeException | Error e) {
                this.failures.add(new Failure("The executor refused to run node " + worker.slot().step() + " (" + e.getClass().getName() + "): " + StepFailure.messageOf(e), e));
                return;
            }
        }
    }

    private void dispatchClosings()
    {
        for (var next = this.generators.nextClosing(); next.isPresent(); next = this.generators.nextClosing())
            this.closings.add(next.get().slot(), List.of(next.get()));
        while (this.room() > 0 && this.closings.hasNext())
            this.closings.closeNext();
    }

    private int room()
    {
        return this.maxConcurrency - this.inFlight.size() - this.closings.running();
    }

    private Worker worker(Command.Dispatch dispatch)
    {
        var task = this.task(dispatch);
        return new Worker(dispatch.slot(), isStopped -> this.signal.within(() -> task.run(isStopped)), this.reports, this.watch);
    }

    /**
     * @return what a worker does for a slot, with everything that it reads
     */
    private Worker.Task task(Command.Dispatch dispatch)
    {
        var slot = dispatch.slot();
        var step = this.stepOf(slot);
        if (step instanceof Step.Generate)
        {
            var item = (Scope.Item) slot.scope();
            var generator = this.generators.get(Generators.streamOf(item));
            return this.task(slot, step, this.values.activation(step, item, generator.isPresent()), generator, dispatch.readyAt());
        }

        var inputs = this.values.inputs(step, slot.scope(), dispatch.reads());
        if (!(dispatch.reads() instanceof Command.Reads.Batch batch))
            return this.task(slot, step, inputs, Optional.empty(), dispatch.readyAt());

        var soFar = this.values.takeFolded(slot);
        return isStopped -> {
            var outcome = this.watch.fold(step, slot, soFar, inputs, OptionalLong.of(dispatch.readyAt()), isStopped);
            return batch.isLast() && outcome instanceof Outcome.Folded(_, var state) ? new Outcome.Completed(slot, state) : outcome;
        };
    }

    private Worker.Task task(Slot slot, Step step, List<Object> inputs, Optional<Generator<?>> generator, long readyAt)
    {
        var onError = this.values.onError(slot);
        return isStopped -> this.watch.execute(step, slot, inputs, this.input, generator, this.signal, onError, OptionalLong.of(readyAt), isStopped);
    }

    private Step stepOf(Slot slot)
    {
        return this.uses.flow().steps().get(slot.step());
    }

    /**
     * Records a report's values, then applies its event: a slot's value is in the heap before any slot that reads it
     * can be dispatched.
     */
    private void take(Report report) throws StepFailure
    {
        this.receive(report);
        this.generators.check();
        this.scheduler.at(report.at());
        switch (report) {
            case Report.Ran(var outcome, _) -> {
                this.values.record(outcome);
                this.follow(Event.of(outcome, this.stepOf(outcome.slot())).map(this.scheduler::apply).orElse(List.of()));
            }
            /* Its failure ends the run */
            case Report.Threw _ -> {}
            /* An item whose closing failed isn't done: what it wrote may not be safe */
            case Report.Closed(var holder, var failures, _) -> {
                if (failures.isEmpty() && this.closings.isOver(holder))
                    this.follow(this.scheduler.apply(new Event.Closed(holder)));
            }
        }
    }

    /**
     * What any report changes, even once the run stopped: what runs, the run's failures, and what there is to close.
     */
    private void receive(Report report)
    {
        this.failures.addAll(report.failures());
        if (report instanceof Report.Ran(Outcome.Generated(var slot, var generator, _, _), _))
            this.generators.created(Generators.streamOf((Scope.Item) slot.scope()), generator);
        if (report instanceof Report.Ran(Outcome.Completed(var slot, var value), _) && this.uses.isOpened(slot.step()))
            this.resources.opened(slot, value);
        /* Last: if memory runs out before, the report comes again once the values are gone */
        if (report instanceof Report.Closed)
            this.closings.reported(report.slot());
        else
            this.inFlight.remove(report.slot());
        this.reports.remove();
    }

    /**
     * Does what the scheduler commands, then what follows from the items and streams that had nothing to wait for.
     */
    private void follow(List<Command> commands) throws StepFailure
    {
        this.handle(commands);
        for (var holder = this.closings.nextReleased(); holder.isPresent(); holder = this.closings.nextReleased())
            this.handle(this.scheduler.apply(new Event.Closed(holder.get())));
    }

    private void handle(List<Command> commands) throws StepFailure
    {
        for (Command command : commands)
        {
            switch (command) {
                case Command.ItemClosed(var item) -> this.values.itemClosed(item);
                case Command.Close(var holder) -> this.closeHeldBy(holder);
                case Command.StreamClosed(var generator, var parent) -> this.generators.streamClosed(new Slot(generator, parent));
                case Command.Restarted(var streams, var ended) -> this.generators.restarted(streams, ended);
                case Command.ItemDerived(var item, var sources) -> this.values.derived(item, sources);
                case Command.ItemAbandoned(var item) -> this.generators.keep(item);
                case Command.AccumulatorAbandoned(var slot, var reads) -> this.values.accumulatorAbandoned(slot, reads);
                case Command.ValueHeld(var value, var windows) -> this.values.held(value, windows);
                case Command.ValueReleased(var value, var isDone) -> this.values.released(value, isDone);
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
            this.closings.add(holder, this.resources.closedWith(item.get()));
        else
            this.generators.streamClosed(holder);

        /* A generator closes after the callbacks of its items: its stream doesn't wait for those left to run */
        if (item.isEmpty() && this.generators.get(holder).isPresent())
            this.closings.release(holder);
        else
            this.closings.await(holder);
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
     * If the run failed, lets go of its values, which may be what fills the memory, interrupts the workers still running, then takes
     * every report left, keeping the failures they carry. What hasn't begun never will, and nothing more is expected of the executor.
     */
    private void stop()
    {
        if (this.failures.isEmpty())
            return;

        this.values.abandon();
        this.closings.leaveExecutor();
        this.inFlight.values().removeIf(worker -> !worker.stop());
        while (!this.inFlight.isEmpty())
            this.awaitReport();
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
            this.closings.add(left.getFirst().slot(), left);
        this.awaitClosings();
    }

    private void awaitClosings()
    {
        this.dispatchClosings();
        while (this.closings.running() > 0)
        {
            this.awaitReport();
            this.dispatchClosings();
        }
    }

    /**
     * Waits for a report for a while, without being interruptible. If the thread is interrupted in the meantime, its flag is set
     * again at the end of the run, the run stops waiting for the executor, and the steps that are still running are interrupted
     * again, as they may have ignored the previous interrupt.
     */
    private void awaitReport()
    {
        try {
            var report = this.nextReport();
            report.ifPresent(this::receive);
            if (report.isEmpty() && this.isExecutorOver())
                this.closings.leaveExecutor();
        }
        catch (InterruptedException _) {
            this.interrupted = true;
            this.closings.leaveExecutor();
            this.inFlight.values().forEach(Worker::stop);
        }
    }

    /**
     * @return the next report, if there is one: it waits for a second at most if the executor may have been shut down
     */
    private Optional<Report> nextReport() throws InterruptedException
    {
        return this.reports.next(this.executor instanceof ExecutorService);
    }

    /**
     * @return whether the executor was shut down and has nothing left to run: it may have dropped what it was handed, and no
     *         report is to come
     */
    private boolean isExecutorOver()
    {
        return this.executor instanceof ExecutorService pool && pool.isTerminated() && this.reports.isEmpty();
    }
}
