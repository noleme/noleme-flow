package com.noleme.flow;

import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.compiler.CompilationException;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.node.Node;
import com.noleme.flow.slice.Slice;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A node knows the line that created it, which is how errors name one that has no name of its own.
 */
class NodeLocationTest
{
    @Test
    void testEveryNodeIsLocatedWhereItIsCreated()
    {
        Map<Node, String> nodes = new LinkedHashMap<>();
        var source = Flow.from(() -> 1); nodes.put(source, here());
        var pipe = source.pipe(i -> i); nodes.put(pipe, here());
        var join = pipe.join(source, Integer::sum); nodes.put(join, here());
        nodes.put(join.sink(_ -> {}), here());
        nodes.put(join.collect(), here());
        nodes.put(join.interruptIf(i -> i > 0), here());
        nodes.put(join.waitFor(pipe), here());
        var stream = timed(); nodes.put(join.stream(_ -> () -> Next.<Integer>end()), here());
        nodes.put(stream.accumulate(), here());
        nodes.put(stream.join(Window.soFar(timed()), (i, _) -> i), here());
        nodes.put(stream.join(Window.before(Duration.ZERO, timed()).on(i -> i, i -> i), Integer::sum), here());
        nodes.put(stream.join(Window.before(Duration.ZERO, timed()).latest().on(i -> i, i -> i), (i, _) -> i), here());
        nodes.put(stream.join(Window.before(Duration.ZERO, timed()).all().on(i -> i, i -> i), (i, _) -> i), here());
        nodes.put(stream.accumulate(Window.tumbling(Duration.ofHours(1)), (_, all) -> all.size()), here());

        nodes.forEach((node, line) -> assertEquals(Optional.of(line), node.getLocation(), node.getClass().getSimpleName()));
    }

    /* In a chain that spans several lines, each step has its own */
    @Test
    void testAChain()
    {
        var source = Flow.from(() -> 1);
        var last = source
            .pipe(i -> i)
            .pipe(i -> i)
        ;

        int start = Integer.parseInt(source.getLocation().orElseThrow().split(":")[1]);
        assertEquals(Optional.of("NodeLocationTest.java:" + (start + 3)), last.getLocation());
    }

    /* A slice's nodes are those of its definition: which use of it created them is told apart */
    @Test
    void testASlice()
    {
        var line = new String[1];
        Slice<FlowOut<Integer>, FlowOut<Integer>> twice = Slice.of("twice", in -> {
            line[0] = here(); return in.pipe(i -> i * 2);
        });

        assertEquals(Optional.of(line(twice, line)), Flow.from(() -> 1).pipe(twice).getLocation());
    }

    @Test
    void testErrorsTellTheLine()
    {
        var plans = Flow.stream(() -> () -> Next.<Integer>end()); var untimed = here();
        var clicks = timed().join(Window.before(Duration.ZERO, plans).on(i -> i, i -> i), Integer::sum); var joined = here();
        var refused = assertThrows(CompilationException.class, () -> Flow.createPipeline(clicks.sink(_ -> {}))).getMessage();

        assertTrue(refused.startsWith("Node StreamJoin(" + joined + ") joins "), refused);
        assertTrue(refused.contains("StreamGenerator(" + untimed + ") has no time"), refused);

        var broken = Flow.from(() -> 1).sink(_ -> { throw new IOException("disk full"); }); var sunk = here();
        var named = Flow.from(() -> 1).sink(_ -> { throw new IOException("disk full"); }).name("orders"); var sunkToo = here();

        assertEquals("Node Sink(" + sunk + ") has thrown an exception (java.io.IOException): disk full", assertThrows(RunException.class, () -> Flow.createPipeline(broken).run()).getMessage());
        assertEquals("Node orders(" + sunkToo + ") has thrown an exception (java.io.IOException): disk full", assertThrows(RunException.class, () -> Flow.createPipeline(named).run()).getMessage());
    }

    private static String line(Slice<FlowOut<Integer>, FlowOut<Integer>> slice, String[] line)
    {
        slice.apply(Flow.from(() -> 1));
        return line[0];
    }

    private static Pipe<Integer, Integer> timed()
    {
        return Flow.stream(() -> () -> Next.<Integer>end()).timed(Instant::ofEpochSecond, Watermarks.bounded(Duration.ZERO));
    }

    /**
     * @return the line that calls this
     */
    private static String here()
    {
        return StackWalker.getInstance().walk(frames -> frames.skip(1).findFirst()).map(frame -> frame.getFileName() + ":" + frame.getLineNumber()).orElseThrow();
    }
}
