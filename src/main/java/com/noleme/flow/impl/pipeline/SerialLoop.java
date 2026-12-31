package com.noleme.flow.impl.pipeline;

import com.noleme.flow.internal.execution.Closing;
import com.noleme.flow.internal.execution.Generators;
import com.noleme.flow.internal.execution.Resources;
import com.noleme.flow.internal.execution.Restarts;
import com.noleme.flow.internal.execution.RunSignal;
import com.noleme.flow.internal.execution.StepFailure;
import com.noleme.flow.internal.heap.Heap;
import com.noleme.flow.internal.heap.StorageFailure;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.internal.watch.Watch;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Runs a compiled flow on the calling thread: a walk over its order, where a stream segment loops over its items and
 * runs its units once per item, a nested segment looping over its own items within each of them, so that one item per
 * level is in memory.
 * <p>
 * Related streams take turns: each turn activates one of them, and runs the item it generated to its end, along with
 * what follows from it: the matches it completes, the windows that close, and the items that waited for it. An item that
 * waits for another stream is paused, and takes no turn. A generator that waits for its next item delays the others.
 * <p>
 * An interruption blocks the steps that wait for the interrupted step, directly or not, in the same scope: those that
 * consume its value, and those that wait for it through {@code waitFor(…)}. The rest of the run, and the other items of a
 * stream, go on. An accumulator is never blocked: it receives whatever items completed, possibly none.
 */
final class SerialLoop
{
    private final Layout layout;
    private final Map<NodeId, Set<NodeId>> followers;
    private final Restarts restarts;
    private final Supplier<Heap> heaps;
    private final Optional<Predicate<NodeId>> turns;
    private final InstantSource clock;

    /**
     * @param heaps creates each run's heap
     */
    SerialLoop(CompiledFlow flow, Supplier<Heap> heaps)
    {
        this(flow, heaps, InstantSource.system());
    }

    /**
     * @param heaps creates each run's heap
     * @param clock tells for how long a stream has been quiet
     */
    SerialLoop(CompiledFlow flow, Supplier<Heap> heaps, InstantSource clock)
    {
        this(flow, heaps, Optional.empty(), clock);
    }

    /**
     * @param heaps creates each run's heap
     * @param turns if present, whether a stream, known by its generator, takes the turn it is offered: the streams of a group
     *              are offered one each, in order, again and again, apart from those that are held back. By default, the
     *              one that is behind the others does
     * @param clock tells for how long a stream has been quiet
     */
    SerialLoop(CompiledFlow flow, Supplier<Heap> heaps, Optional<Predicate<NodeId>> turns, InstantSource clock)
    {
        this.layout = new Layout(flow);
        this.followers = flow.followers();
        this.restarts = Restarts.of(flow);
        this.heaps = heaps;
        this.turns = turns;
        this.clock = clock;
    }

    /**
     * @throws StepFailure as soon as an actor fails, or an item's callback, or the closing of a generator or of what a
     *                     step opened; if closing fails after another failure, it is suppressed
     * @throws StorageFailure as soon as the run's store or a codec fails; if a step failed first, and closing the store
     *                        fails then, it is suppressed
     */
    void run(Input input, WriteableOutput output) throws StepFailure
    {
        this.run(input, output, Watch.NONE, new RunSignal());
    }

    /**
     * @param signal tells the run that it has to end, or that it is interrupted
     */
    void run(Input input, WriteableOutput output, Watch watch, RunSignal signal) throws StepFailure
    {
        var resources = new Resources(signal);
        var generators = new Generators(this.followers, this.restarts);
        try (var heap = this.heaps.get().watchedBy(watch)) {
            try {
                new Walk(this.layout, input, output, heap, resources, generators, this.turns, this.clock, watch, signal).run();

                if (heap.holdsItemValues())
                    throw new IllegalStateException("the run ended with values of stream items left");
                generators.runDone();
            }
            catch (Throwable e) {
                /* Its values may be what fills the memory, and closing takes some */
                heap.abandon();
                Closing.runAllAfter(e, left(generators, resources));
                throw e;
            }
            Closing.runAll(left(generators, resources));
        }
    }

    /**
     * @return what to close as the run ends, in order: a generator may read what a step opened
     */
    private static List<Closing> left(Generators generators, Resources resources)
    {
        return Stream.concat(generators.closedWithRun().stream(), resources.closedWithRun().stream()).toList();
    }
}
