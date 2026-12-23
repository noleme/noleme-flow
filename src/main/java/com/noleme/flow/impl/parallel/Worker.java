package com.noleme.flow.impl.parallel;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.loader.Loader;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.execution.StepExecution;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.io.input.Input;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Runs one dispatched slot on a thread of the executor, and posts exactly one report for it, whatever happens.
 */
final class Worker implements Runnable
{
    private final Slot slot;
    private final Step step;
    private final List<Object> inputs;
    private final Optional<Generator<?>> generator;
    private final Input input;
    private final Map<NodeId, Loader<DeadLetter<Object>>> letters;
    private final Consumer<Report> reports;
    /* Guarded by this, which is never held while the step runs: the thread running the step, while it does */
    private Thread thread;
    private boolean stopped;
    private boolean interrupted;

    /**
     * @param inputs what the step takes
     * @param generator for a generator activation, the generator, unless the step has to create it
     * @param input the run's
     * @param letters the flow's
     */
    Worker(Slot slot, Step step, List<Object> inputs, Optional<Generator<?>> generator, Input input, Map<NodeId, Loader<DeadLetter<Object>>> letters, Consumer<Report> reports)
    {
        this.slot = slot;
        this.step = step;
        this.inputs = inputs;
        this.generator = generator;
        this.input = input;
        this.letters = letters;
        this.reports = reports;
    }

    Slot slot()
    {
        return this.slot;
    }

    @Override
    public void run()
    {
        Report report = new Report.Skipped(this.slot);
        try {
            if (this.begin())
            {
                var outcome = StepExecution.execute(this.step, this.slot, this.inputs, this.input, this.generator);
                report = new Report.Ran(StepExecution.absorb(outcome, this.step, this.inputs, this.letters));
            }
        }
        catch (Throwable e) {
            report = new Report.Threw(this.slot, e);
        }
        finally {
            this.end();
            this.reports.accept(report);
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
