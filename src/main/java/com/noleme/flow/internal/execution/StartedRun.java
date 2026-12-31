package com.noleme.flow.internal.execution;

import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.io.output.Output;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;

/**
 * A run that executes on its own thread. This is a platform thread, so the JVM keeps running until the run is over. A virtual
 * thread wouldn't be suited for this: a pipeline runs all of its steps on this thread, and their computations would prevent other
 * virtual threads from using its carrier.
 */
public final class StartedRun implements RunningFlow
{
    private final FutureTask<Output> task;
    private final Thread thread;
    private final RunSignal signal = new RunSignal();

    private StartedRun(Body body)
    {
        this.task = new FutureTask<>(() -> body.run(this.signal));
        /* By default, this thread would be a daemon if it was created by one, such as a virtual thread */
        this.thread = Thread.ofPlatform().name("flow-run").daemon(false).unstarted(this.task);
    }

    /**
     * The code of a runtime, which is executed by the thread of the run.
     */
    @FunctionalInterface
    public interface Body
    {
        Output run(RunSignal signal) throws RunException;
    }

    public static RunningFlow of(Body body)
    {
        var run = new StartedRun(body);
        run.thread.start();
        return run;
    }

    @Override
    public void end()
    {
        this.signal.end();
    }

    @Override
    public boolean end(Duration atMost)
    {
        this.checkCanWait();
        this.end();
        boolean hasEnded = false;
        boolean isInterrupted = false;
        try {
            hasEnded = this.thread.join(atMost);
        }
        catch (InterruptedException _) {
            isInterrupted = true;
        }
        if (!hasEnded)
            this.interrupt();
        while (this.thread.isAlive())
        {
            try {
                this.thread.join();
            }
            /* The run is interrupted again, as a step may have ignored the previous interrupt */
            catch (InterruptedException _) {
                isInterrupted = true;
                this.interrupt();
            }
        }
        if (isInterrupted)
            Thread.currentThread().interrupt();
        return hasEnded;
    }

    @Override
    public void interrupt()
    {
        this.signal.interrupt();
        this.thread.interrupt();
    }

    @Override
    public Output output() throws RunException, InterruptedException
    {
        this.checkCanWait();
        try {
            return this.task.get();
        }
        catch (ExecutionException e) {
            switch (e.getCause()) {
                case RunException failure -> throw failure;
                case Error error -> throw error;
                case RuntimeException unexpected -> throw unexpected;
                case Throwable other -> throw new IllegalStateException(other);
            }
        }
    }

    /**
     * A step can't wait for its own run, as it would be waiting for itself. Interrupting it wouldn't help, since
     * {@link #end(Duration)} waits until every step has returned.
     */
    private void checkCanWait()
    {
        if (Thread.currentThread() == this.thread || this.signal.isRunBy(Thread.currentThread()))
            throw new IllegalStateException("A step can't wait for the end of its own run, as it would be waiting for itself: call end() instead, which returns immediately");
    }
}
