package com.noleme.flow.impl.pipeline;

import com.noleme.flow.actor.generator.Generator;
import com.noleme.flow.actor.generator.Next;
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
import com.noleme.flow.internal.model.Requirement;
import com.noleme.flow.internal.model.Step;
import com.noleme.flow.internal.model.Unit;
import com.noleme.flow.internal.stream.StreamGroup;
import com.noleme.flow.internal.stream.progress.Change;
import com.noleme.flow.internal.stream.progress.RelatedItem;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.WriteableOutput;

import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Runs a compiled flow on the calling thread: a walk over its order, where a stream segment loops over its items and
 * runs its units once per item, a nested segment looping over its own items within each of them, so that one item per
 * level is in memory.
 *
 * Related streams take turns: each turn activates one of them, and runs the item it generated to its end, along with
 * what follows from it: the matches it completes, the windows that close, and the items that waited for it. An item that
 * waits for another stream is paused, and takes no turn. A generator that waits for its next item delays the others.
 *
 * An interruption blocks the steps that wait for the interrupted step, directly or not, in the same scope: those that
 * consume its value, and those that wait for it through {@code waitFor(…)}. The rest of the run, and the other items of a
 * stream, go on. An accumulator is never blocked: it receives whatever items completed, possibly none.
 */
final class SerialLoop
{
    private final CompiledFlow flow;
    /*
     * Each step is known by its index: its position in the flow's order, where a segment's generator comes right before
     * the units of its items, nested segments included. A run walks these arrays and never looks a step up by its id.
     */
    private final NodeId[] ids;
    private final Map<NodeId, Integer> index;
    private final Step[] steps;
    /* For each step, the ids of the steps whose values it consumes, in the order of Step.inputs() */
    private final NodeId[][] inputs;
    /* For each step, how many steps consume its value */
    private final int[] consumers;
    /* For the first generator of each group of related streams, the group and all of its generators; null for the others */
    private final Unit.Group[] groups;
    private final int[][] generators;
    /* The steps that open a resource */
    private final boolean[] opens;
    /* For each step that ends a stream, that stream's generator, and -1 for the others */
    private final int[] stops;
    /* Which steps have their last value so far read */
    private final boolean[] latest;
    /* For each step, how many windows read its value once told the key of its item */
    private final int[] windows;
    private final Map<NodeId, Set<NodeId>> followers;
    /* Which steps bring an item to a window as they complete */
    private final boolean[] arrives;
    /* For each step that waits for another stream, itself and what comes after it in its item; null for the others */
    private final BitSet[] after;
    /* For each generator, how many steps run per item of its stream, nested ones included: they are the indices right after it */
    private final int[] segmentSizes;
    /* For each step, how many streams enclose the scope it runs in; for a generator, the scope its stream runs within */
    private final int[] levels;
    /* For an accumulator, the index of its stream's generator */
    private final int[] streams;
    /* For each step, the steps that wait for it: those that consume its value, and those that ignore it */
    private final int[][] waiters;
    /* For each step whose items a stream's accumulators read, how many of them do */
    private final int[] accumulators;
    /* How many levels the flow's scopes have, the root one included */
    private final int depth;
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
        this.flow = flow;
        this.heaps = heaps;
        this.turns = turns;
        this.clock = clock;

        List<NodeId> order = new ArrayList<>();
        Map<NodeId, Integer> levels = new HashMap<>();
        Map<NodeId, Integer> sizes = new HashMap<>();
        flatten(flow.order(), 0, order, levels, sizes);

        this.index = new HashMap<>();
        for (NodeId id : order)
            this.index.put(id, this.index.size());

        int size = order.size();
        this.ids = order.toArray(NodeId[]::new);
        this.steps = new Step[size];
        this.inputs = new NodeId[size][];
        this.consumers = new int[size];
        this.segmentSizes = new int[size];
        this.levels = new int[size];
        this.streams = new int[size];
        this.waiters = new int[size][];
        this.accumulators = new int[size];
        this.groups = new Unit.Group[size];
        this.generators = new int[size][];
        this.opens = new boolean[size];
        this.stops = new int[size];
        this.latest = new boolean[size];
        this.windows = new int[size];
        this.followers = flow.followers();
        this.arrives = new boolean[size];
        this.after = new BitSet[size];

        Map<NodeId, List<Integer>> waiting = new HashMap<>();
        flow.requirements().forEach((step, requirements) -> {
            for (Requirement requirement : requirements)
                waiting.computeIfAbsent(requirement.step(), _ -> new ArrayList<>()).add(this.index.get(step));
        });
        var windows = flow.windows();
        int deepest = 0;
        for (int i = 0; i < size; i++)
        {
            NodeId id = this.ids[i];
            Step step = flow.steps().get(id);
            this.steps[i] = step;
            this.opens[i] = Opening.isDoneBy(step);
            this.inputs[i] = step.inputs().toArray(NodeId[]::new);
            this.consumers[i] = flow.consumersOf(id);
            this.windows[i] = windows.getOrDefault(id, 0);
            this.segmentSizes[i] = sizes.getOrDefault(id, 0);
            this.levels[i] = levels.get(id);
            this.waiters[i] = waiting.getOrDefault(id, List.of()).stream()
                .mapToInt(Integer::intValue)
                .toArray()
            ;
            this.stops[i] = Optional.ofNullable(flow.stops().get(id)).map(this.index::get).orElse(-1);
            switch (step) {
                case Step.CombineSoFar(_, _, _, var read) -> this.latest[this.index.get(read)] = true;
                case Step.ItemKey _ -> this.arrives[i] = true;
                case Step.AccumulateWindow(_, _, var input, _) -> this.arrives[this.index.get(input)] = true;
                case Step.Accumulate(_, _, var stream) -> {
                    this.streams[i] = this.index.get(flow.generatorOf(stream).orElseThrow());
                    this.accumulators[this.index.get(stream)]++;
                }
                default -> {}
            }
            deepest = Math.max(deepest, this.levels[i] + (step.startsStream() ? 1 : 0));
        }
        this.depth = deepest + 1;
        for (Unit unit : flow.order())
        {
            if (!(unit instanceof Unit.Group group))
                continue;
            int[] generators = group.segments().stream().mapToInt(segment -> this.index.get(segment.generator())).toArray();
            this.groups[generators[0]] = group;
            this.generators[generators[0]] = generators;
            for (int generator : generators)
                this.findWaits(generator);
        }
    }

    private void findWaits(int generator)
    {
        int to = generator + 1 + this.segmentSizes[generator];
        for (int i = generator + 1; i < to; i++)
        {
            if (this.flow.requirements().get(this.ids[i]).stream().anyMatch(requirement -> requirement instanceof Requirement.Passed))
                this.after[i] = this.after(i, generator + 1, to);
        }
    }

    /**
     * @return the step, and those of its item that wait for it, directly or not. A stream that the item starts comes with
     *         all of its steps as soon as one of them does: the loop runs it in one go
     */
    private BitSet after(int step, int from, int to)
    {
        var after = new BitSet();
        Queue<Integer> queue = new ArrayDeque<>(List.of(step));
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (index < from || index >= to || after.get(index))
                continue;
            after.set(index);
            for (int waiting : this.waiters[index])
                queue.add(waiting);
            for (int i = from; i < to; i += this.segmentSizes[i] + 1)
            {
                if (index >= i && index <= i + this.segmentSizes[i])
                    IntStream.rangeClosed(i, i + this.segmentSizes[i]).forEach(queue::add);
            }
        }
        return after;
    }

    /**
     * @throws StepFailure as soon as an actor fails, or an item's callback, or the closing of a generator or of what a
     *                     step opened; if closing fails after another failure, it is suppressed
     * @throws StorageFailure as soon as the run's store or a codec fails; if a step failed first, and closing the store
     *                        fails then, it is suppressed
     */
    void run(Input input, WriteableOutput output) throws StepFailure
    {
        /* Closed in the reverse order: a generator may read what a step opened */
        try (var heap = this.heaps.get(); var resources = new Resources(); var generators = new Generators(this.followers)) {
            this.runUnits(0, this.steps.length, Scope.ROOT, new Run(input, output, heap, resources, generators, this.steps.length, this.depth));

            if (heap.holdsItemValues())
                throw new IllegalStateException("Internal error: the run ended with values of stream items left");
            generators.runDone();
        }
    }

    /**
     * Runs the steps of one scope, in order: the root scope, or one item. A segment runs its whole stream in place, and
     * a group all of its streams.
     *
     * @param from the first index of the scope's units
     * @param to the index after its last one
     */
    private void runUnits(int from, int to, Scope scope, Run run) throws StepFailure
    {
        for (int i = from; i < to; i++)
        {
            /* The steps that an item can't run yet, or already ran */
            if (run.skipped.get(i))
                i += this.segmentSizes[i];
            else if (this.groups[i] != null)
            {
                int[] generators = this.generators[i];
                this.runGroup(this.groups[i], generators, run);
                /* The streams' steps, which ran once per item: the segments of a group follow each other */
                i = generators[generators.length - 1] + this.segmentSizes[generators[generators.length - 1]];
            }
            else if (this.steps[i] instanceof Step.Generate)
            {
                this.runStream(i, scope, run);
                i += this.segmentSizes[i];
            }
            else
                this.runStep(i, scope, from, to, run);
        }
    }

    private void runStep(int index, Scope scope, int from, int to, Run run) throws StepFailure
    {
        if (this.isBlocked(index, run))
            return;
        if (this.after[index] != null && index != run.resumed && run.group.mustWait(run.item, this.ids[index]))
        {
            run.skipped.or(this.after[index]);
            run.waiting.add(index);
            return;
        }

        Step step = this.steps[index];
        List<Object> inputs = new ArrayList<>(this.inputs[index].length);
        if (step instanceof Step.Accumulate)
        {
            int generator = this.streams[index];
            inputs.add(run.heap.consumeAll(this.inputs[index][0], this.ids[generator], scope, run.items[generator]));
        }
        else {
            for (NodeId required : this.inputs[index])
                inputs.add(run.heap.consume(required, scope));
            if (step instanceof Step.CombineSoFar(_, _, _, var read))
                inputs.add(run.heap.latest(read));
            if (step instanceof Step.CombineLatestWithin)
            {
                var latest = run.group.latest(run.item, this.ids[index]);
                latest.ifPresent(value -> run.generators.read(run.item.scope(), (Scope.Item) value.scope()));
                inputs.add(latest.map(run.heap::held));
            }
        }

        var slot = new Slot(this.ids[index], scope);
        this.apply(index, StepExecution.execute(step, slot, inputs, run.input, Optional.empty()), run, from, to);
    }

    /**
     * Runs a stream to its end. One whose generator is blocked doesn't start, and its generator isn't created. Its
     * accumulators then receive no items.
     *
     * @param parent the scope the stream runs within
     */
    private void runStream(int generator, Scope parent, Run run) throws StepFailure
    {
        run.items[generator] = 0;
        run.ended[generator] = this.isBlocked(generator, run);
        while (!run.ended[generator])
        {
            if (this.turns.isEmpty() || this.turns.get().test(this.ids[generator]))
                this.activate(generator, parent, run);
        }
        this.closeStream(generator, parent, run);
    }

    /**
     * Runs related streams in turns until each is over. As for a single one, a stream whose generator is blocked doesn't
     * start.
     */
    private void runGroup(Unit.Group group, int[] generators, Run run) throws StepFailure
    {
        run.group = new StreamGroup(this.flow, group, this.clock);
        for (int generator : generators)
        {
            run.items[generator] = 0;
            if (this.isBlocked(generator, run))
                run.group.stopped(this.ids[generator]);
        }
        this.settle(run);

        boolean open = true;
        while (open)
        {
            open = false;
            boolean stalled = true;
            for (int generator : generators)
            {
                NodeId id = this.ids[generator];
                if (run.group.isOver(id))
                    this.closeStream(generator, Scope.ROOT, run);
                /* A stream made from the items of others gets its own from the turns of those */
                else if (this.steps[generator] instanceof Step.Generate)
                {
                    open = true;
                    if (run.group.isHeldBack(id))
                        continue;
                    stalled = false;
                    if (this.turns.map(turns -> turns.test(id)).orElseGet(() -> run.group.isBehind(id)))
                    {
                        this.activate(generator, Scope.ROOT, run);
                        this.settle(run);
                    }
                }
            }
            if (open && stalled)
                throw new IllegalStateException("Internal error: each stream is held back by another among " + Arrays.stream(generators).mapToObj(generator -> this.ids[generator]).toList());
        }
        run.group.finish();
        run.group = null;
    }

    /**
     * Does everything that follows from the last turn.
     */
    private void settle(Run run) throws StepFailure
    {
        for (var change = run.group.next(); change.isPresent(); change = run.group.next())
        {
            switch (change.get()) {
                case Change.Matched(var item, var left, var right) ->
                    this.derive(item, List.of(left, right), Arrays.asList(run.heap.held(left), run.heap.held(right)), run);
                case Change.WindowClosed(var item, var start, var values) ->
                    this.derive(item, values, List.of(start, values.stream().map(run.heap::held).toList()), run);
                case Change.Resumed(var item, var step) -> this.resume(item, this.index.get(step), run);
                case Change.Abandoned(var item, var step) -> this.abandon(item, this.index.get(step), run);
                case Change.LetGo(var value) -> {
                    run.heap.letGo(value);
                    run.generators.letGo((Scope.Item) value.scope());
                    closeGenerators(run);
                }
                case Change.Dropped(var value) -> run.heap.letGo(value);
            }
        }
    }

    /**
     * Runs an item made from those of other streams.
     *
     * @param sources the slots of the values it's made from
     * @param inputs what the actor that makes it takes
     */
    private void derive(RelatedItem item, List<Slot> sources, List<Object> inputs, Run run) throws StepFailure
    {
        var scope = item.scope();
        int index = this.index.get(scope.generator());
        run.items[index] = scope.index() + 1;
        run.generators.derived(scope, sources.stream().map(source -> (Scope.Item) source.scope()).toList());

        run.item = item;
        var outcome = StepExecution.execute(this.steps[index], new Slot(scope.generator(), scope), inputs, run.input, Optional.empty());
        this.apply(index, outcome, run, index + 1, index + 1 + this.segmentSizes[index]);
        this.runItem(index, scope, run);
    }

    /**
     * Runs the steps of an item that waited for others to be past it, and those that come after.
     */
    private void resume(RelatedItem item, int step, Run run) throws StepFailure
    {
        var paused = run.paused.remove(item);
        int generator = this.index.get(item.scope().generator());
        int from = generator + 1;

        run.item = item;
        run.resumed = step;
        run.waiting.addAll(paused.waiting());
        run.waiting.remove(step);
        run.abandoned.or(paused.abandoned());
        System.arraycopy(paused.blocked(), 0, run.blocked[1], from, paused.blocked().length);
        /* Everything else already ran, or still waits */
        run.skipped.set(from, from + this.segmentSizes[generator]);
        run.skipped.andNot(this.after[step]);
        run.waiting.forEach(waiting -> run.skipped.or(this.after[waiting]));
        run.skipped.or(run.abandoned);
        this.runItem(generator, item.scope(), run);
        run.resumed = -1;
    }

    /**
     * Gives up on the steps of an item that wait for what won't come. The item is replayed by another run: it isn't done.
     */
    private void abandon(RelatedItem item, int step, Run run) throws StepFailure
    {
        var paused = run.paused.get(item);
        paused.waiting().remove(step);
        paused.abandoned().or(this.after[step]);
        run.generators.keep(item.scope());
        run.group.abandoned(item, id -> this.after[step].get(this.index.get(id)));
        if (paused.waiting().isEmpty())
        {
            run.paused.remove(item);
            run.item = item;
            this.closeItem(this.index.get(item.scope().generator()), item.scope(), run);
            run.group.closed(item);
        }
    }

    /**
     * Lets go of the generator of a stream that is over, if it was created and wasn't already.
     */
    private void closeStream(int generator, Scope parent, Run run) throws StepFailure
    {
        if (run.instances[generator] instanceof AutoCloseable)
        {
            run.generators.streamClosed(new Slot(this.ids[generator], parent));
            closeGenerators(run);
        }
        run.instances[generator] = null;
    }

    private static void closeGenerators(Run run) throws StepFailure
    {
        for (var closing = run.generators.nextClosing(); closing.isPresent(); closing = run.generators.nextClosing())
            closing.get().run();
    }

    /**
     * Calls a stream's generator once, and runs the item it generated, if any.
     */
    private void activate(int index, Scope parent, Run run) throws StepFailure
    {
        NodeId generatorId = this.ids[index];
        Optional<Generator<?>> generator = Optional.ofNullable(run.instances[index]);
        List<Object> inputs = List.of();
        if (generator.isEmpty())
        {
            inputs = new ArrayList<>(this.inputs[index].length);
            for (NodeId required : this.inputs[index])
                inputs.add(run.heap.consume(required, parent));
        }

        var scope = new Scope.Item(parent, generatorId, run.items[index]);
        var slot = new Slot(generatorId, scope);
        switch (StepExecution.execute(this.steps[index], slot, inputs, run.input, generator)) {
            case Outcome.Failed(_, var error) -> throw new StepFailure(slot, error);
            /* The supplier itself interrupted: the stream doesn't start */
            case Outcome.Interrupted _ -> this.stopped(index, run);
            case Outcome.Completed _, Outcome.Timed _ -> throw new IllegalStateException("A generator step completed without generating: " + generatorId);
            case Outcome.Generated(_, var created, var next) -> {
                if (generator.isEmpty())
                    this.created(index, scope, created, run);
                boolean related = run.group != null && parent instanceof Scope.Root;
                switch (next) {
                    case Next.Item<?>(var value, var onDone) -> {
                        run.items[index]++;
                        onDone.ifPresent(callback -> run.generators.generated(scope, callback));
                        if (related)
                            run.item = run.group.generated(generatorId);
                        this.keep(index, slot, value, run);
                        this.runItem(index, scope, run);
                    }
                    /* The next activation tries the same item again */
                    case Next.Skip<?> _ -> {
                        if (related)
                            run.group.skipped(generatorId);
                    }
                    case Next.Stop<?> _ -> this.stopped(index, run);
                    case Next.End<?> _ -> {
                        run.ended[index] = true;
                        if (related)
                            run.group.ended(generatorId);
                    }
                }
            }
        }
    }

    private void created(int index, Scope.Item scope, Generator<?> generator, Run run)
    {
        run.instances[index] = generator;
        if (generator instanceof AutoCloseable)
            run.generators.created(Generators.streamOf(scope), generator);
    }

    /**
     * A generator stopped, or its supplier interrupted: its stream won't generate again, although it may have more items.
     */
    private void stopped(int generator, Run run)
    {
        run.ended[generator] = true;
        if (run.group != null && this.levels[generator] == 0)
            run.group.stopped(this.ids[generator]);
    }

    /**
     * Ends a stream of the root scope where it is, because an item says so.
     */
    private void stop(int generator, Run run)
    {
        run.ended[generator] = true;
        if (run.group != null)
            run.group.stop(this.ids[generator]);
    }

    /**
     * Runs an item as far as it goes: to its end, unless some of its steps wait for another stream.
     *
     * @param generator the index of the segment's generator, whose steps are the indices right after it
     */
    private void runItem(int generator, Scope.Item scope, Run run) throws StepFailure
    {
        this.runUnits(generator + 1, generator + 1 + this.segmentSizes[generator], scope, run);
        if (run.group == null || !(scope.parent() instanceof Scope.Root))
        {
            this.closeItem(generator, scope, run);
            return;
        }

        var pending = (BitSet) run.abandoned.clone();
        run.waiting.forEach(waiting -> pending.or(this.after[waiting]));
        run.group.passed(run.item, id -> pending.get(this.index.get(id)));
        if (run.waiting.isEmpty())
        {
            this.closeItem(generator, scope, run);
            run.group.closed(run.item);
        }
        else
            this.pause(generator, run);
        run.skipped.clear();
        run.abandoned.clear();
        run.waiting.clear();
    }

    private void pause(int generator, Run run)
    {
        int from = generator + 1;
        int to = from + this.segmentSizes[generator];
        boolean[] blocked = run.blocked[1];
        run.paused.put(run.item, new Paused(new TreeSet<>(run.waiting), (BitSet) run.abandoned.clone(), Arrays.copyOfRange(blocked, from, to)));
        Arrays.fill(blocked, from, to, false);
    }

    /**
     * Lets go of an item whose steps all ran, or won't.
     */
    private void closeItem(int generator, Scope.Item scope, Run run) throws StepFailure
    {
        int from = generator + 1;
        int to = from + this.segmentSizes[generator];
        Arrays.fill(run.blocked[this.levels[generator] + 1], from, to, false);

        /* Values left in the item are inputs of blocked steps: only those its accumulators read are kept */
        boolean accumulated = run.heap.retain(new Slot(this.ids[generator], scope), this.accumulators[generator]);
        for (int i = from; i < to; i++)
        {
            accumulated |= run.heap.retain(new Slot(this.ids[i], scope), this.accumulators[i]);
            /* A nested stream's values live in its own items, which retained them as they closed */
            if (this.steps[i] instanceof Step.Generate)
                i += this.segmentSizes[i];
        }

        Closing.runAll(run.resources.closedWith(scope));
        run.generators.itemClosed(scope, accumulated);
        closeGenerators(run);
    }

    /**
     * @param from the first index an interruption may block, the rest of the run being out of its scope
     * @param to the index after the last one an interruption may block
     */
    private void apply(int index, Outcome outcome, Run run, int from, int to) throws StepFailure
    {
        switch (outcome) {
            case Outcome.Completed(var slot, var value) -> {
                if (this.steps[index] instanceof Step.Collect(_, var identifier, _))
                    run.output.set(identifier, value);
                if (this.opens[index])
                    run.resources.opened(slot, value);
                this.keep(index, slot, value, run);
                if (this.stops[index] >= 0)
                    this.stop(this.stops[index], run);
            }
            case Outcome.Timed(var slot, var value, var time) -> {
                /* Only related streams have a use for it */
                if (run.group != null)
                    run.group.timed(run.item, Optional.of(time));
                this.keep(index, slot, value, run);
            }
            case Outcome.Interrupted _ -> this.block(index, run.blocked[this.levels[index] + (this.steps[index].startsStream() ? 1 : 0)], from, to);
            case Outcome.Failed(var slot, var error) -> throw new StepFailure(slot, error);
            case Outcome.Generated(var slot, _, _) -> throw new IllegalStateException("Only a generator step generates: " + slot.step());
        }
    }

    private void keep(int index, Slot slot, Object value, Run run) throws StepFailure
    {
        int consumers = this.consumers[index] + this.windows[index];
        if (this.latest[index])
        {
            run.generators.keep((Scope.Item) slot.scope());
            var outdated = run.heap.pushLatest(slot, value, consumers);
            if (outdated.isPresent())
                run.generators.letGo((Scope.Item) outdated.get().scope());
            closeGenerators(run);
        }
        else if (this.opens[index])
            run.heap.pushOpened(slot, value, consumers);
        else
            run.heap.push(slot, value, consumers);
        if (this.arrives[index])
            this.arrive(index, slot, value, run);
    }

    /**
     * An item reaches the windows that a step brings it to: those that keep it hold the value they relate, which is the one
     * a key was told from, or the step's own.
     */
    private void arrive(int index, Slot slot, Object value, Run run)
    {
        var related = this.steps[index] instanceof Step.ItemKey(_, _, var input) ? new Slot(input, slot.scope()) : slot;
        int windows = run.group.arrived(run.item, slot.step(), value);
        for (int i = 0; i < windows; i++)
        {
            run.heap.hold(related);
            run.generators.keep((Scope.Item) slot.scope());
        }
    }

    private void block(int interrupted, boolean[] blocked, int from, int to)
    {
        Queue<Integer> queue = new ArrayDeque<>();
        for (int waiting : this.waiters[interrupted])
            queue.add(waiting);
        while (!queue.isEmpty())
        {
            int index = queue.poll();
            if (this.steps[index] instanceof Step.Accumulate || index < from || index >= to || blocked[index])
                continue;
            blocked[index] = true;
            for (int waiting : this.waiters[index])
                queue.add(waiting);
        }
    }

    /**
     * A step is blocked by an interruption in its own scope, or in any scope enclosing it.
     */
    private boolean isBlocked(int index, Run run)
    {
        for (int level = 0; level <= this.levels[index]; level++)
        {
            if (run.blocked[level][index])
                return true;
        }
        return false;
    }

    /**
     * Lays the order's units out as one sequence, each segment's generator right before its items' units.
     */
    private static void flatten(List<? extends Unit> units, int level, List<NodeId> order, Map<NodeId, Integer> levels, Map<NodeId, Integer> sizes)
    {
        for (Unit unit : units)
        {
            switch (unit) {
                case Unit.Single(var step) -> {
                    order.add(step);
                    levels.put(step, level);
                }
                case Unit.Segment(var generator, var inner) -> {
                    order.add(generator);
                    levels.put(generator, level);
                    int start = order.size();
                    flatten(inner, level + 1, order, levels, sizes);
                    sizes.put(generator, order.size() - start);
                }
                case Unit.Group(var segments) -> flatten(segments, level, order, levels, sizes);
            }
        }
    }

    /**
     * The state of one run, owned by the calling thread. Its arrays are indexed like the loop's.
     */
    private static final class Run
    {
        final Input input;
        final WriteableOutput output;
        final Heap heap;
        final Resources resources;
        final Generators generators;
        /* By level, what interruptions blocked: in the root scope, then in the current item of each level, cleared after that item */
        final boolean[][] blocked;
        /*
         * For each generator, how many items its latest stream generated, whether it won't generate more, and its instance:
         * the run's Generators only know those to close, since most have nothing to
         */
        final long[] items;
        final boolean[] ended;
        final Generator<?>[] instances;

        /* The group of streams that runs, null outside of one, and the item that runs in it */
        StreamGroup group;
        RelatedItem item;
        /* What that item doesn't run this time, and which of its steps wait for another stream, or won't run at all */
        final BitSet skipped = new BitSet();
        final Set<Integer> waiting = new TreeSet<>();
        final BitSet abandoned = new BitSet();
        /* The step whose wait is over, -1 if the item runs for the first time */
        int resumed = -1;
        final Map<RelatedItem, Paused> paused = new HashMap<>();

        Run(Input input, WriteableOutput output, Heap heap, Resources resources, Generators generators, int steps, int depth)
        {
            this.input = input;
            this.output = output;
            this.heap = heap;
            this.resources = resources;
            this.generators = generators;
            this.blocked = new boolean[depth][steps];
            this.items = new long[steps];
            this.ended = new boolean[steps];
            this.instances = new Generator<?>[steps];
        }
    }

    /**
     * An item that waits for other streams.
     *
     * @param waiting the steps that do
     * @param abandoned the steps that won't run
     * @param blocked which steps an interruption blocked, from the first of the item on
     */
    private record Paused(Set<Integer> waiting, BitSet abandoned, boolean[] blocked) {}
}
