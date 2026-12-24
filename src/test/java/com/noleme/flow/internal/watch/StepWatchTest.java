package com.noleme.flow.internal.watch;

import com.noleme.flow.internal.model.NodeId;
import com.noleme.flow.listener.FlowStep;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

class StepWatchTest
{
    private static final NodeId A = new NodeId("a", Optional.of("reads"), "reads");
    private static final NodeId B = new NodeId("b", Optional.of("reads"), "reads");

    /* A line that creates two streams gives both the same name, so they are one step */
    @Test
    void testStreamsThatShareAStepAreAsFarAsTheLastOne()
    {
        var watch = new StepWatch(new FlowStep(Optional.of("reads"), "reads", FlowStep.Kind.GENERATOR, true));
        Assertions.assertEquals(Optional.empty(), watch.state().watermark());

        watch.reached(B, at(6));
        watch.reached(A, at(8));
        Assertions.assertEquals(Optional.of(at(6)), watch.state().watermark());
        watch.reached(B, at(9));
        Assertions.assertEquals(Optional.of(at(8)), watch.state().watermark());

        watch.over(A);
        Assertions.assertEquals(Optional.of(at(9)), watch.state().watermark());
        watch.over(B);
        Assertions.assertEquals(Optional.empty(), watch.state().watermark());
    }

    private static Instant at(long second)
    {
        return Instant.ofEpochSecond(second);
    }
}
