package com.noleme.flow.impl.parallel.scheduler;

import com.noleme.flow.DeadLetter;
import com.noleme.flow.Flow;
import com.noleme.flow.FlowOut;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.impl.parallel.scheduler.RandomTimedFlowsTest.Loop;
import com.noleme.flow.internal.compiler.Compiler;
import com.noleme.flow.node.Node;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static com.noleme.flow.interruption.InterruptionException.interrupt;

/**
 * Random flows whose steps are skipped here and there, in streams started by the items of others, on both runtimes. What each
 * step gives is worked out on its own, as a function of its item.
 */
@Timeout(120)
class RandomSkipsTest
{
    private static final int SEEDS = 2_000;

    @ParameterizedTest
    @EnumSource
    void testWhatGoesOn(Loop loop)
    {
        int skips = check(loop, 0, SEEDS);
        Assertions.assertTrue(skips > SEEDS, "only " + skips + " steps were skipped");
    }

    /**
     * @return how many steps were skipped
     */
    static int check(Loop loop, int from, int to)
    {
        List<String> failures = new ArrayList<>();
        int skips = 0;
        for (int seed = from; seed < to; seed++)
        {
            var graph = new Graph(new Random(seed));
            try {
                RandomTimedFlowsTest.run(Compiler.compile(graph.ends), loop, seed);
                for (Told step : graph.told)
                {
                    var expected = step.all();
                    skips += (int) expected.stream().filter("skipped"::equals).count();
                    Assertions.assertEquals(expected.stream().filter(value -> !value.equals("skipped")).sorted().toList(), graph.got(step), step.name);
                }
                Assertions.assertEquals(List.of(), graph.problems);
            }
            catch (Exception | AssertionError e) {
                failures.add("seed " + seed + ": " + e + "\n  " + String.join("\n  ", graph.text));
            }
        }
        Assertions.assertTrue(failures.isEmpty(), () -> failures.size() + " flows fail. The smallest, " + Collections.min(failures, Comparator.comparing(String::length)));
        return skips;
    }

    /**
     * @param streams the streams it runs in, the outermost first
     * @param after the streams that have to be over before it runs
     * @param taken whether the error branch that the node belongs to is used for an item, always true if it doesn't belong to one
     * @param value what it gives for an item, known by its index in each of these streams, if it isn't skipped
     */
    private record Told(String name, FlowOut<Integer> node, List<Stream> streams, Set<Stream> after, Predicate<List<Integer>> taken, Function<List<Integer>, Optional<Integer>> value)
    {
        boolean isTaken(List<Integer> item)
        {
            return this.taken.test(item.subList(0, this.streams.size()));
        }

        Optional<Integer> of(List<Integer> item)
        {
            return this.value.apply(item.subList(0, this.streams.size()));
        }

        boolean isWithin(Told other)
        {
            return this.streams.size() >= other.streams.size() && this.streams.subList(0, other.streams.size()).equals(other.streams);
        }

        List<String> all()
        {
            List<List<Integer>> items = List.of(List.of());
            for (Stream stream : this.streams)
                items = items.stream().flatMap(item -> IntStream.range(0, stream.size(item)).mapToObj(i -> append(item, i))).toList();
            return items.stream().map(this::of).map(value -> value.map(String::valueOf).orElse("skipped")).toList();
        }
    }

    /**
     * @param origin the step whose value tells how many items it has: none if that was skipped
     */
    private record Stream(String name, Told origin)
    {
        int size(List<Integer> item)
        {
            return this.origin.of(item).map(value -> Math.floorMod(value, 4)).orElse(0);
        }
    }

    private static List<Integer> append(List<Integer> item, int index)
    {
        var appended = new ArrayList<>(item);
        appended.add(index);
        return appended;
    }

    private static final class Graph
    {
        private final Random random;
        private final List<Told> told = new ArrayList<>();
        private final List<Node> ends = new ArrayList<>();
        private final List<String> text = new ArrayList<>();
        private final List<String> log = Collections.synchronizedList(new ArrayList<>());
        private final List<String> problems = Collections.synchronizedList(new ArrayList<>());

        Graph(Random random)
        {
            this.random = random;
            for (int i = 0; i < 2; i++)
            {
                int value = random.nextInt(10);
                this.tell("s" + i, Flow.from(() -> value), List.of(), Set.of(), _ -> true, _ -> Optional.of(value), "" + value);
            }
            int steps = 3 + random.nextInt(12);
            for (int i = 0; i < steps; i++)
                this.addStep("n" + i);
            for (Told step : this.told)
                this.ends.add(step.node.sink(value -> this.log.add(step.name + ": " + value)));
        }

        List<String> got(Told step)
        {
            String prefix = step.name + ": ";
            return List.copyOf(this.log).stream().filter(line -> line.startsWith(prefix)).map(line -> line.substring(prefix.length())).sorted().toList();
        }

        private Told any(List<Told> among)
        {
            return among.get(this.random.nextInt(among.size()));
        }

        private void addStep(String name)
        {
            var step = this.any(this.told);
            /* Of two steps, one runs within the streams of the other */
            var other = this.any(this.told.stream().filter(one -> step.isWithin(one) || one.isWithin(step)).toList());
            var inner = step.isWithin(other) ? step : other;
            /* An item can't use what its whole stream gives */
            if (List.of(step, other).stream().anyMatch(one -> inner.streams.stream().anyMatch(one.after::contains)))
                return;
            var both = new HashSet<>(step.after);
            both.addAll(other.after);
            int rest = this.random.nextInt(3);

            switch (this.random.nextInt(14)) {
                case 0, 1 -> this.tell(name, step.node.interruptIf(i -> Math.floorMod(i, 3) == rest), step.streams, step.after, step::isTaken, item -> step.of(item).filter(i -> Math.floorMod(i, 3) != rest), step.name + " unless it's " + rest + " modulo 3");
                case 2 -> {
                    var node = step.node.pipe(i -> {
                        if (Math.floorMod(i, 3) == rest)
                            throw new IOException("unreachable");
                        return i + 1;
                    }).nonFatal();
                    this.tell(name, node, step.streams, step.after, step::isTaken, item -> step.of(item).filter(i -> Math.floorMod(i, 3) != rest).map(i -> i + 1), step.name + " + 1, which fails if it's " + rest + " modulo 3");
                }
                case 3 -> this.tell(name, step.node.join(other.node, Integer::sum), inner.streams, both, item -> step.isTaken(item) && other.isTaken(item), item -> step.of(item).flatMap(left -> other.of(item).map(right -> left + right)), step.name + " + " + other.name);
                case 4, 5 -> this.tell(name, step.node.or(other.node), inner.streams, both, item -> step.isTaken(item) || other.isTaken(item), item -> step.of(item).or(() -> other.of(item)), step.name + " or " + other.name);
                case 6 -> {
                    int value = this.random.nextInt(10);
                    boolean isSkipped = value == 0;
                    var node = step.node.orElse(() -> {
                        if (isSkipped)
                            throw interrupt();
                        return value;
                    });
                    this.tell(name, node, step.streams, step.after, step::isTaken, item -> step.of(item).or(() -> Optional.of(value).filter(_ -> !isSkipped && step.isTaken(item))), step.name + " or else " + (isSkipped ? "nothing" : value));
                }
                case 7 -> {
                    /* Within a stream that the step doesn't run in: all of it has to be over, whatever it gives */
                    if (!step.isWithin(other))
                    {
                        both.add(other.streams.get(step.streams.size()));
                        this.tell(name, step.node.waitFor(other.node), step.streams, both, step::isTaken, step::of, step.name + " waitFor all of " + other.name);
                        return;
                    }
                    this.tell(name, step.node.waitFor(other.node), step.streams, both, item -> step.isTaken(item) && other.isTaken(item), item -> step.of(item).filter(_ -> other.of(item).isPresent()), step.name + " waitFor " + other.name);
                }
                case 8 -> {
                    if (step.streams.size() == 3)
                        return;
                    int parallelism = 1 + this.random.nextInt(3);
                    var stream = new Stream(name, step);
                    var node = step.node.stream(origin -> {
                        int[] next = { 0 };
                        return () -> next[0] < Math.floorMod(origin, 4) ? Next.item(origin + next[0]++) : Next.end();
                    }).setMaxParallelism(parallelism);
                    var streams = new ArrayList<>(step.streams);
                    streams.add(stream);
                    this.tell(name, node, streams, step.after, step::isTaken, item -> step.of(item).map(origin -> origin + item.getLast()), "stream of " + step.name + ", " + parallelism + " at once");
                }
                /* The step can fail in two ways, each of which has its own error branch */
                case 9, 10 -> {
                    int second = (rest + 1) % 3;
                    List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
                    var node = step.node.pipe(i -> {
                            if (Math.floorMod(i, 3) == rest)
                                throw new IOException("unreachable");
                            if (Math.floorMod(i, 3) == second)
                                throw new IllegalStateException("closed");
                            return i + 1;
                        })
                        .onError(IOException.class, errors::add)
                        .onError((i, _) -> Math.floorMod(i, 3) == second, errors::add)
                        .onError(nothing -> nothing.sink(letter -> this.problems.add("the previous branches handle all the failures, but the last one received " + letter)))
                    ;
                    this.tell(name, node, step.streams, step.after, step::isTaken, item -> step.of(item).filter(i -> Math.floorMod(i, 3) != rest && Math.floorMod(i, 3) != second).map(i -> i + 1), step.name + " + 1, which fails if it's " + rest + " or " + second + " modulo 3");
                    for (int modulo : List.of(rest, second))
                    {
                        Function<List<Integer>, Optional<Integer>> failed = item -> step.of(item).filter(i -> Math.floorMod(i, 3) == modulo);
                        this.tell(name + "e" + modulo, errors.removeFirst().pipe(DeadLetter::value), step.streams, step.after, item -> failed.apply(item).isPresent(), failed, "the failures of " + name + " whose value is " + modulo + " modulo 3");
                    }
                }
                /* The step fails, and the value of another step, if it has one, determines which branch handles the failure */
                case 11, 12 -> {
                    if (!step.isWithin(other))
                        return;
                    List<FlowOut<DeadLetter<Integer>>> errors = new ArrayList<>();
                    var node = step.node.pipe(i -> {
                            if (Math.floorMod(i, 3) != rest)
                                throw new IOException("unreachable");
                            return i + 1;
                        })
                        .onError(other.node, i -> Math.floorMod(i, 2) == 0, errors::add)
                        .onError(errors::add)
                    ;
                    this.tell(name, node, step.streams, both, step::isTaken, item -> step.of(item).filter(i -> Math.floorMod(i, 3) == rest).map(i -> i + 1), step.name + " + 1, which fails unless it's " + rest + " modulo 3");
                    for (boolean isEven : List.of(true, false))
                    {
                        Function<List<Integer>, Optional<Integer>> failed = item -> step.of(item).filter(i -> Math.floorMod(i, 3) != rest && other.of(item).filter(told -> Math.floorMod(told, 2) == 0).isPresent() == isEven);
                        this.tell(name + (isEven ? "even" : "odd"), errors.removeFirst().pipe(DeadLetter::value), step.streams, both, item -> failed.apply(item).isPresent(), failed, "the failures of " + name + (isEven ? ", if " : ", unless ") + other.name + " is even");
                    }
                }
                default -> {
                    if (step.streams.isEmpty())
                        return;
                    var after = new HashSet<>(step.after);
                    after.add(step.streams.getLast());
                    var origin = step.streams.getLast().origin;
                    /* Depending on where the step comes, so that a seed gives the same flow */
                    if (this.told.size() % 3 != 0)
                    {
                        var added = step.node.accumulate(() -> 1, (total, i) -> {
                            if (Math.floorMod(i, 3) == rest)
                                throw interrupt();
                            return 31 * total + i;
                        });
                        this.tell(name, added, step.streams.subList(0, step.streams.size() - 1), after, origin::isTaken, item -> Optional.of(IntStream.range(0, step.streams.getLast().size(item)).mapToObj(i -> step.of(append(item, i)))
                            .flatMap(Optional::stream).filter(i -> Math.floorMod(i, 3) != rest).reduce(1, (total, i) -> 31 * total + i)).filter(_ -> origin.isTaken(item)), step.name + " in order, unless it's " + rest + " modulo 3");
                        return;
                    }
                    var node = step.node.accumulate(values -> values.stream().mapToInt(Integer::intValue).sum());
                    this.tell(name, node, step.streams.subList(0, step.streams.size() - 1), after, origin::isTaken, item -> Optional.of(IntStream.range(0, step.streams.getLast().size(item)).mapToObj(i -> step.of(append(item, i))).mapToInt(value -> value.orElse(0)).sum()).filter(_ -> origin.isTaken(item)), "sum of " + step.name);
                }
            }
        }

        private void tell(String name, FlowOut<Integer> node, List<Stream> streams, Set<Stream> after, Predicate<List<Integer>> taken, Function<List<Integer>, Optional<Integer>> value, String text)
        {
            this.told.add(new Told(name, node, streams, after, taken, value));
            this.text.add(name + " = " + text);
        }
    }
}
