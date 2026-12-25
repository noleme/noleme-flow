package com.noleme.flow.internal.execution;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.actor.generator.Rewindable;
import com.noleme.flow.internal.model.CompiledFlow;
import com.noleme.flow.internal.model.NodeId;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The generators of a run's streams, from their creation to their closing, and the callbacks of the items they generated
 * ({@link Next.Item#onDone()}). Owned by a single thread: the runtime's loop, which also runs the callbacks.
 * <p>
 * An item is done once it closed, nothing keeps it (a window, a join that may read its value, an item made from it that isn't done, or items
 * that read it in a window and may be generated again),
 * and what accumulated it is done: the item enclosing its stream, or the run at the root. A generator can be closed once its
 * stream closed and none of its items' callbacks is left to run, or as the run ends.
 * <p>
 * A stream is known by the slot of its generator in the scope the stream runs within.
 */
public final class Generators implements AutoCloseable
{
    private final Map<Slot, Live> live = new LinkedHashMap<>();
    /* Of the items that aren't done, apart from those accumulated */
    private final Map<Scope.Item, Callback> callbacks = new HashMap<>();
    /* By scope, the callbacks of the items accumulated in it: they run once it's done */
    private final Map<Scope, List<Callback>> accumulated = new HashMap<>();
    /* How many things keep each item from being done, for those that something does */
    private final Map<Scope.Item, Integer> keepers = new HashMap<>();
    /* The closed items among them, and whether each was accumulated */
    private final Map<Scope.Item, Boolean> held = new HashMap<>();
    private final Queue<Closing> closings = new ArrayDeque<>();
    /* By stream then index, the generated items that aren't done, with what each of them and those before it keep. Only if items
       read others in a window */
    private final Map<Slot, NavigableMap<Long, List<Scope.Item>>> undone = new HashMap<>();
    private final Map<NodeId, Set<NodeId>> followers;
    private final Restarts restarts;
    /* Whether each generator of the root scope that was created is, and those that weren't checked */
    private final Map<NodeId, Boolean> rewindable = new HashMap<>();
    private final Queue<Slot> unchecked = new ArrayDeque<>();

    /**
     * @param followers as {@link CompiledFlow#followers()} tells
     */
    public Generators(Map<NodeId, Set<NodeId>> followers, Restarts restarts)
    {
        this.followers = followers;
        this.restarts = restarts;
    }

    /**
     * @return the generator of a stream, if it was created and the stream goes on
     */
    public Optional<Generator<?>> get(Slot stream)
    {
        return Optional.ofNullable(this.live.get(stream)).map(live -> live.generator);
    }

    /**
     * Records a stream's generator. Recording it again changes nothing. A loop that keeps its generators itself only has to
     * record those that {@link #mustKnow} tells.
     */
    public void created(Slot stream, Generator<?> generator)
    {
        this.live.computeIfAbsent(stream, _ -> {
            if (generator instanceof Rewindable || this.restarts.isRelated(stream.step()))
                this.unchecked.add(stream);
            return new Live(generator);
        });
    }

    public boolean mustKnow(NodeId id, Generator<?> generator)
    {
        return generator instanceof AutoCloseable || generator instanceof Rewindable || this.restarts.isRelated(id);
    }

    /**
     * To call before the first item of a generator that was just created goes further.
     *
     * @throws StepFailure if a stream may start over, and that would lose items or count some twice
     */
    public void check() throws StepFailure
    {
        for (var stream = this.unchecked.poll(); stream != null; stream = this.unchecked.poll())
        {
            this.rewindable.put(stream.step(), this.live.get(stream).generator instanceof Rewindable);
            var refusal = this.restarts.refuse(stream.step(), this.rewindable);
            if (refusal.isPresent())
                throw new StepFailure(stream, new IllegalStateException(refusal.get()));
        }
    }

    /**
     * Records the callback of an item its generator just yielded.
     */
    public void generated(Scope.Item item, Runnable onDone)
    {
        this.callbacks.put(item, new Callback(item, Optional.of(onDone), List.of()));
        if (!this.followers.isEmpty())
            this.undone.computeIfAbsent(streamOf(item), _ -> new TreeMap<>()).put(item.index(), new ArrayList<>());
        Optional.ofNullable(this.live.get(streamOf(item))).ifPresent(live -> live.pending++);
    }

    /**
     * Records an item made from others: they aren't done before it is.
     */
    public void derived(Scope.Item item, List<Scope.Item> sources)
    {
        sources.forEach(this::keep);
        this.callbacks.put(item, new Callback(item, Optional.empty(), sources));
    }

    /**
     * Records that an item read the value of another. If another run generates it again, it has to read the same. That run
     * starts from the first item that isn't done, so the value isn't done before the item and all those generated before it.
     */
    public void read(Scope.Item item, Scope.Item source)
    {
        var callback = this.callbacks.get(item);
        if (callback != null && callback.onDone().isPresent())
            this.keepFor(item, source);
        else if (callback != null)
            callback.sources().forEach(origin -> this.read(origin, source));
    }

    /**
     * If the items of the origin's stream wait themselves for those of the source's, each could wait for the other. Then only
     * what else the source was made from is kept: the value may be missing in another run.
     */
    private void keepFor(Scope.Item origin, Scope.Item source)
    {
        if (origin.generator().equals(source.generator()) || this.followers.getOrDefault(origin.generator(), Set.of()).contains(source.generator()))
        {
            Optional.ofNullable(this.callbacks.get(source)).ifPresent(callback -> callback.sources().forEach(from -> this.keepFor(origin, from)));
            return;
        }
        this.keep(source);
        this.undone.get(streamOf(origin)).get(origin.index()).add(source);
    }

    /**
     * Keeps an item from being done until {@link #letGo} is called as many times, even once it closed. An item that isn't let
     * go of is never done.
     */
    public void keep(Scope.Item item)
    {
        this.keepers.merge(item, 1, Integer::sum);
    }

    /**
     * @throws StepFailure if a callback fails
     */
    public void letGo(Scope.Item item) throws StepFailure
    {
        if (this.keepers.merge(item, -1, Integer::sum) > 0)
            return;

        this.keepers.remove(item);
        var accumulated = this.held.remove(item);
        if (accumulated != null)
            this.release(item, accumulated);
    }

    /**
     * @param accumulated whether an accumulator still has to read a value of the item
     * @throws StepFailure if a callback fails
     */
    public void itemClosed(Scope.Item item, boolean accumulated) throws StepFailure
    {
        if (this.callbacks.isEmpty() && this.accumulated.isEmpty())
            return;

        if (this.keepers.containsKey(item))
            this.held.put(item, accumulated);
        else
            this.release(item, accumulated);
    }

    /**
     * To call once a stream closed. Its generator may never have been created.
     */
    public void streamClosed(Slot stream)
    {
        Optional.ofNullable(this.live.get(stream)).ifPresent(live -> {
            live.closed = true;
            this.closeIfOver(stream, live);
        });
    }

    /**
     * To call once nothing of these streams is in progress, and they start over: their items that aren't done never will be,
     * and their generators go back to them.
     *
     * @param ended the generators related to them that ended before, on their own
     * @throws StepFailure if a generator fails to, or if one that ended had items they need
     */
    public void restarted(Set<Slot> streams, Set<NodeId> ended) throws StepFailure
    {
        var gone = ended.stream().filter(id -> this.rewindable.containsKey(id) && this.restarts.bound().contains(id)).findFirst();
        if (gone.isPresent())
            throw new StepFailure(new Slot(gone.get(), Scope.ROOT), new IllegalStateException("The stream of " + gone.get() + " has ended, and one that is related to it starts over: its items won't come again. It can only end once the others can't start over any more"));

        /* The others go on from where they are. The last item of one may still be read by those that come */
        var others = streams.stream().filter(stream -> this.live.containsKey(stream) && !(this.live.get(stream).generator instanceof Rewindable)).collect(Collectors.toSet());
        Predicate<Slot> isOver = stream -> isFrom(stream, one -> streams.contains(one) && !others.contains(one));
        for (var items : List.of(this.callbacks, this.keepers, this.held))
            items.keySet().removeIf(item -> isOver.test(streamOf(item)));
        this.undone.keySet().removeIf(isOver);
        this.accumulated.keySet().removeIf(scope -> scope instanceof Scope.Item item && isOver.test(streamOf(item)));
        /* The streams that their items started are over, and nothing they wait for is left */
        for (Slot stream : List.copyOf(this.live.keySet()))
        {
            if (!streams.contains(stream) && isOver.test(stream))
                this.toClose(stream, this.live.remove(stream));
        }
        for (Slot stream : streams)
        {
            var live = this.live.get(stream);
            if (live == null || !(live.generator instanceof Rewindable rewindable))
                continue;
            live.pending = 0;
            try {
                rewindable.rewind();
            }
            catch (Exception e) {
                throw new StepFailure(stream, e);
            }
        }
    }

    /**
     * To call once a run succeeded: what was accumulated at the root is done.
     *
     * @throws StepFailure if a callback fails
     */
    public void runDone() throws StepFailure
    {
        /* An item made from others that were accumulated too lets go of them */
        for (var released = this.accumulated.remove(Scope.ROOT); released != null; released = this.accumulated.remove(Scope.ROOT))
            this.run(released);
    }

    /**
     * To call once a run ended, however it did: every generator left can be closed.
     */
    public void runEnded()
    {
        this.live.forEach(this::toClose);
        this.live.clear();
    }

    /**
     * @return a generator to close, which this forgets, if there is one
     */
    public Optional<Closing> nextClosing()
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

        var closings = List.copyOf(this.closings);
        this.closings.clear();
        Closing.runAll(closings);
    }

    /**
     * @return how many streams, items and scopes it still knows something of, for tests
     */
    int size()
    {
        return Stream.of(this.live, this.callbacks, this.accumulated, this.keepers, this.held, this.undone).mapToInt(Map::size).sum();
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
            for (Scope.Item source : callback.sources())
                this.letGo(source);
            if (callback.onDone().isEmpty())
                continue;

            try {
                callback.onDone().get().run();
            }
            catch (RuntimeException e) {
                throw new StepFailure(new Slot(callback.item().generator(), callback.item()), e);
            }

            var stream = streamOf(callback.item());
            if (this.undone.containsKey(stream))
                this.done(stream, callback.item().index());
            Optional.ofNullable(this.live.get(stream)).ifPresent(live -> {
                live.pending--;
                this.closeIfOver(stream, live);
            });
        }
    }

    private void done(Slot stream, long index) throws StepFailure
    {
        var undone = this.undone.get(stream);
        var kept = undone.remove(index);
        if (undone.isEmpty())
            this.undone.remove(stream);
        var before = undone.lowerEntry(index);
        if (before != null)
            before.getValue().addAll(kept);
        else {
            for (Scope.Item source : kept)
                this.letGo(source);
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
     * @return whether the stream is one of those, or an item of one started it, directly or not
     */
    private static boolean isFrom(Slot stream, Predicate<Slot> streams)
    {
        return streams.test(stream) || stream.scope() instanceof Scope.Item item && isFrom(streamOf(item), streams);
    }

    /**
     * @return the stream an item belongs to, or a generator activation does
     */
    public static Slot streamOf(Scope.Item item)
    {
        return new Slot(item.generator(), item.parent());
    }

    /**
     * What follows once an item is done.
     *
     * @param onDone what its generator asked for
     * @param sources the items it was made from, which it doesn't keep any more
     */
    private record Callback(Scope.Item item, Optional<Runnable> onDone, List<Scope.Item> sources) {}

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
