package com.noleme.flow.impl.parallel;

import com.noleme.flow.compiler.RunException;
import com.noleme.flow.impl.parallel.scheduler.Scheduler;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Restarts;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.heap.StorageFailure;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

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
 * still running, and takes every report left before it throws: a run returns once none of its actors runs. It doesn't wait
 * for the steps that the executor hasn't begun, which never run.
 * <p>
 * Closing a generator, or what a step opened, may block, so it runs on the executor too, counts against the cap, and is
 * never interrupted. The scheduler commands it, and the item or the stream is only over once it's done. A generator whose
 * items have callbacks left to run is the exception: it closes after them, and no step waits for that. Everything is closed
 * before a run returns: once it stopped, on virtual threads, as the executor may be busy with something else, or shut down.
 */
final class ParallelLoop
{
    private final CompiledFlow flow;
    private final ValueUses uses;
    private final Map<NodeId, Set<NodeId>> followers;
    private final Restarts restarts;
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
        this.uses = new ValueUses(flow);
        this.followers = flow.followers();
        this.restarts = Restarts.of(flow);
    }

    /**
     * Runs the flow once, and returns once none of its actors runs.
     *
     * @param executor runs one task per dispatched slot; the loop never shuts it down, and notices if something else does
     *                 when it's an {@code ExecutorService}
     * @param maxConcurrency how many slots may run at once; empty for no cap
     * @throws RunException if an actor failed: the first failure's exception is the direct cause, and later failures are
     *                      suppressed. Also if the calling thread was interrupted, whose interrupt flag is then set
     *                      again; if an item's callback failed, or closing a generator did; if the run's store or a
     *                      codec failed; if the run stalled; or if its state turned out inconsistent.
     * @throws Error an actor's {@link Error}, as is: it wins over any exception
     */
    void run(Input input, WriteableOutput output, Executor executor, OptionalInt maxConcurrency) throws RunException
    {
        this.run(input, output, executor, maxConcurrency, Watch.NONE, new RunSignal());
    }

    /**
     * @param signal tells the run that it has to end, or that it is interrupted
     */
    void run(Input input, WriteableOutput output, Executor executor, OptionalInt maxConcurrency, Watch watch, RunSignal signal) throws RunException
    {
        try (var heap = this.heaps.get().watchedBy(watch)) {
            new ParallelRun(this.uses, input, output, executor, heap, new Generators(this.followers, this.restarts), maxConcurrency, this.clock, watch, signal).run();
        }
        /* The store failed as it was created or closed: during the run, it is one of the run's failures */
        catch (StorageFailure e) {
            throw new RunException(e.getMessage(), e.getCause());
        }
    }
}
