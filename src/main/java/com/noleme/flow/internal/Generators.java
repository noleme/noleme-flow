package com.noleme.flow.internal;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;

/**
 * The generators of a run's streams, from their creation to their closing, and the callbacks of the items they generated
 * ({@link Next.Item#onDone()}). Owned by a single thread: the runtime's loop, which also runs the callbacks.
 * <p>
 * An item is done once it closed, {@code Latest} holds no value of it, and what accumulated it is done: the item enclosing
 * its stream, or the run at the root. A generator can be closed once its stream closed and none of its items' callbacks is
 * left to run, or as the run ends.
 * <p>
 * A stream is known by the slot of its generator in the scope the stream runs within.
 */
final class Generators implements AutoCloseable
{
    private final Heap heap;
    private final Map<Slot, Live> live = new LinkedHashMap<>();
    /* Of the items that aren't done, apart from those accumulated */
    private final Map<Scope.Item, Callback> callbacks = new HashMap<>();
    /* By scope, the callbacks of the items accumulated in it: they run once it's done */
    private final Map<Scope, List<Callback>> accumulated = new HashMap<>();
    /* The closed items that Latest holds a value of, and whether each was accumulated */
    private final Map<Scope.Item, Boolean> held = new LinkedHashMap<>();
    private final Queue<Closing> closings = new ArrayDeque<>();

    /**
     * @param heap the run's values, which tell what {@code Latest} holds
     */
    Generators(Heap heap)
    {
        this.heap = heap;
    }

    /**
     * @return the generator of a stream, if it was created and the stream goes on
     */
    Optional<Generator<?>> get(Slot stream)
    {
        return Optional.ofNullable(this.live.get(stream)).map(live -> live.generator);
    }

    /**
     * Records a stream's generator. Recording it again changes nothing. A loop that keeps its generators itself only has to
     * record those to close.
     */
    void created(Slot stream, Generator<?> generator)
    {
        this.live.computeIfAbsent(stream, _ -> new Live(generator));
    }

    /**
     * Records the callback of an item its generator just yielded.
     */
    void generated(Scope.Item item, Runnable onDone)
    {
        this.callbacks.put(item, new Callback(item, onDone));
        Optional.ofNullable(this.live.get(streamOf(item))).ifPresent(live -> live.pending++);
    }

    /**
     * @param accumulated whether an accumulator still has to read a value of the item
     * @throws StepFailure if a callback fails
     */
    void itemClosed(Scope.Item item, boolean accumulated) throws StepFailure
    {
        if (this.callbacks.isEmpty() && this.accumulated.isEmpty())
            return;

        if (this.heap.holdsLatest(item))
            this.held.put(item, accumulated);
        else
            this.release(item, accumulated);
    }

    /**
     * To call once a value read through {@code Latest} was replaced, which may let go of the item it came from.
     *
     * @throws StepFailure if a callback fails
     */
    void latestReplaced() throws StepFailure
    {
        if (this.held.isEmpty())
            return;

        for (Scope.Item item : List.copyOf(this.held.keySet()))
        {
            if (!this.heap.holdsLatest(item))
                this.release(item, this.held.remove(item));
        }
    }

    /**
     * To call once a stream closed. Its generator may never have been created.
     */
    void streamClosed(Slot stream)
    {
        Optional.ofNullable(this.live.get(stream)).ifPresent(live -> {
            live.closed = true;
            this.closeIfOver(stream, live);
        });
    }

    /**
     * To call once a run succeeded: what was accumulated at the root is done.
     *
     * @throws StepFailure if a callback fails
     */
    void runDone() throws StepFailure
    {
        this.run(Optional.ofNullable(this.accumulated.remove(Scope.ROOT)).orElse(List.of()));
    }

    /**
     * To call once a run ended, however it did: every generator left can be closed.
     */
    void runEnded()
    {
        this.live.forEach(this::toClose);
        this.live.clear();
    }

    /**
     * @return a generator to close, which this forgets, if there is one
     */
    Optional<Closing> nextClosing()
    {
        return Optional.ofNullable(this.closings.poll());
    }

    /**
     * Ends the run, and closes every generator left on the calling thread, whatever the others throw.
     *
     * @throws StepFailure if closing one fails; the failures after the first are suppressed
     */
    @Override
    public void close() throws StepFailure
    {
        this.runEnded();

        Queue<Throwable> failures = new ArrayDeque<>();
        for (var closing = this.nextClosing(); closing.isPresent(); closing = this.nextClosing())
        {
            try {
                closing.get().run();
            }
            catch (StepFailure | Error e) {
                failures.add(e);
            }
        }
        if (failures.isEmpty())
            return;

        var first = failures.poll();
        failures.forEach(first::addSuppressed);
        if (first instanceof Error error)
            throw error;
        throw (StepFailure) first;
    }

    /**
     * An item closed, and nothing holds its values: it is done, unless it was accumulated, along with the items of its own
     * streams that were accumulated in it.
     */
    private void release(Scope.Item item, boolean accumulated) throws StepFailure
    {
        List<Callback> released = Optional.ofNullable(this.accumulated.remove(item)).orElseGet(ArrayList::new);
        Optional.ofNullable(this.callbacks.remove(item)).ifPresent(released::add);
        if (released.isEmpty())
            return;

        if (accumulated)
            this.accumulated.computeIfAbsent(item.parent(), _ -> new ArrayList<>()).addAll(released);
        else
            this.run(released);
    }

    private void run(List<Callback> released) throws StepFailure
    {
        for (Callback callback : released)
        {
            try {
                callback.action().run();
            }
            catch (RuntimeException e) {
                throw new StepFailure(new Slot(callback.item().generator(), callback.item()), e);
            }

            var stream = streamOf(callback.item());
            Optional.ofNullable(this.live.get(stream)).ifPresent(live -> {
                live.pending--;
                this.closeIfOver(stream, live);
            });
        }
    }

    private void closeIfOver(Slot stream, Live live)
    {
        if (live.closed && live.pending == 0)
        {
            this.live.remove(stream);
            this.toClose(stream, live);
        }
    }

    private void toClose(Slot stream, Live live)
    {
        if (live.generator instanceof AutoCloseable closeable)
            this.closings.add(new Closing(stream, closeable));
    }

    /**
     * @return the stream an item belongs to, or a generator activation does
     */
    static Slot streamOf(Scope.Item item)
    {
        return new Slot(item.generator(), item.parent());
    }

    /**
     * A generator to close.
     */
    record Closing(Slot stream, AutoCloseable generator)
    {
        /**
         * Closes the generator on the calling thread. The thread's interrupt flag is set aside meanwhile: some clients
         * refuse to close when it's set.
         *
         * @throws StepFailure if closing fails
         */
        void run() throws StepFailure
        {
            boolean interrupted = Thread.interrupted();
            try {
                this.generator.close();
            }
            catch (Exception e) {
                throw new StepFailure(this.stream, e);
            }
            finally {
                if (interrupted)
                    Thread.currentThread().interrupt();
            }
        }
    }

    private record Callback(Scope.Item item, Runnable action) {}

    private static final class Live
    {
        final Generator<?> generator;
        /* How many callbacks of its items haven't run */
        int pending;
        /* Its stream closed */
        boolean closed;

        Live(Generator<?> generator)
        {
            this.generator = generator;
        }
    }
}
