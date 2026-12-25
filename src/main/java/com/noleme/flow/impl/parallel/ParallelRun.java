package com.noleme.flow.impl.parallel;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.scheduler.Command;
import com.noleme.flow.impl.parallel.scheduler.Event;
import com.noleme.flow.impl.parallel.scheduler.Scheduler;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Resources;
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
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * One run of a flow, as {@link ParallelLoop} describes. Its state is owned by the thread that runs it, apart from the queue
 * its workers post their reports to.
 */
final class ParallelRun
{
    private final ValueUses uses;
    private final Input input;
    private final Executor executor;
    private final Scheduler scheduler;
    private final Heap heap;
    private final RunValues values;
    private final Resources resources = new Resources();
    private final Generators generators;
    private final Closings closings;
    private final int maxConcurrency;
    /* Each dispatch gets exactly one report: from its worker, or from the loop if it couldn't be submitted */
    private final BlockingQueue<Report> reports = new LinkedBlockingQueue<>();
    /* Dispatched slots whose report hasn't been taken */
    private final Map<Slot, Worker> inFlight = new HashMap<>();
    /* Whether the calling thread was interrupted: its flag is set again on the way out */
    private boolean interrupted;
    private final Failures failures = new Failures();
    private final Watch watch;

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
        Watch watch
    )
    {
        this.watch = watch;
        this.uses = uses;
        this.input = input;
        this.executor = executor;
        this.scheduler = new Scheduler(uses.flow(), clock, this::holds, watch);
        this.heap = heap;
        this.values = new RunValues(uses, heap, generators, output);
        this.generators = generators;
        this.closings = new Closings(executor, this.reports::add, watch);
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
        this.failures.throwFirst();
    }

    /**
     * Hands what there is to close, then every slot the scheduler allows, to the executor, each slot with its inputs
     * read from the heap. Nothing goes out once the run failed.
     */
    private void dispatch()
    {
        if (!this.failures.isEmpty())
            return;

        this.dispatchClosings();
        List<Worker> workers = this.scheduler.poll(this.room()).stream()
            .map(this::worker)
            .toList()
        ;
        for (int i = 0; i < workers.size(); i++)
        {
            this.inFlight.put(workers.get(i).slot(), workers.get(i));
            try {
                this.executor.execute(workers.get(i));
            }
            /* Rejected: neither this slot nor the rest of the batch will reach a worker, so the loop reports them */
            catch (RuntimeException | Error e) {
                for (Worker rejected : workers.subList(i, workers.size()))
                {
                    this.inFlight.put(rejected.slot(), rejected);
                    this.reports.add(new Report.Threw(rejected.slot(), e, 0));
                }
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
        return new Worker(dispatch.slot(), this.task(dispatch), this.reports::add, this.watch);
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
        return _ -> this.watch.execute(step, slot, inputs, this.input, generator, this.uses.flow().letters(), OptionalLong.of(readyAt));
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
            case Report.Skipped(var slot, _) -> throw new IllegalStateException("the worker of " + slot + " skipped its step, but the run didn't stop");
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
        if (report instanceof Report.Closed)
            this.closings.reported();
        else
            this.inFlight.remove(report.slot());
        this.failures.addAll(report.failures());
        if (report instanceof Report.Ran(Outcome.Generated(var slot, var generator, _, _), _))
            this.generators.created(Generators.streamOf((Scope.Item) slot.scope()), generator);
        if (report instanceof Report.Ran(Outcome.Completed(var slot, var value), _) && this.uses.isOpened(slot.step()))
            this.resources.opened(slot, value);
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
            this.closings.add(left.getFirst().slot(), left);
        this.awaitClosings();
    }

    private void awaitClosings()
    {
        this.dispatchClosings();
        while (this.closings.running() > 0)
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
}
