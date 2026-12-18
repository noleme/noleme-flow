package com.noleme.flow.contract;

import com.noleme.flow.Flow;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.io.output.Recipient;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;

/**
 * Inputs read by sources, and outputs collected by recipients.
 */
public class IoContractTest
{
    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testStringKeyedInput(Runtimes runtime) throws Exception
    {
        var input = Input.of("count", 3).and("label", "items");
        var result = Flow.<Integer>from("count").join(Flow.<String>from("label"), (count, label) -> count + " " + label).collect("result");

        var output = runtime.run(input, result);

        Assertions.assertTrue(input.has("count"));
        Assertions.assertEquals(3, input.get("count"));
        Assertions.assertEquals("3 items", output.get(result));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testMissingInputFailsTheRun(Runtimes runtime)
    {
        var result = Flow.from(Input.key(String.class)).collect();

        Assertions.assertThrows(RunException.class, () -> runtime.run(result));
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Runtimes.class)
    void testOutputAccessors(Runtimes runtime) throws Exception
    {
        var collected = Flow.from(() -> 42).collect("answer");
        Recipient<Integer> interrupted = Flow.from(() -> 1).interrupt().collect("nothing");

        var output = runtime.run(collected, interrupted);

        Assertions.assertTrue(output.has(collected));
        Assertions.assertFalse(output.has(interrupted));
        Assertions.assertEquals(42, output.get("answer"));
        Assertions.assertEquals(42, output.get("answer", Integer.class));
        Assertions.assertNull(output.get("unknown", Integer.class));
        Assertions.assertThrows(ClassCastException.class, () -> output.get("answer", String.class));
        Assertions.assertNotNull(output.startTime());
        Assertions.assertFalse(output.endTime().isBefore(output.startTime()));
    }

    @Test
    void testElapsedTimeString()
    {
        Assertions.assertEquals("250ms", elapsed(Duration.ofMillis(250)));
        Assertions.assertEquals("3s, 5ms", elapsed(Duration.ofSeconds(3).plusMillis(5)));
        Assertions.assertEquals("2min, 0s, 0ms", elapsed(Duration.ofMinutes(2)));
        Assertions.assertEquals("1h, 0min, 7s, 0ms", elapsed(Duration.ofHours(1).plusSeconds(7)));
        Assertions.assertEquals("2d, 0h, 0min, 0s, 1ms", elapsed(Duration.ofDays(2).plusMillis(1)));
    }

    private static String elapsed(Duration duration)
    {
        var start = Instant.parse("2026-01-01T00:00:00Z");
        var end = start.plus(duration);
        Output output = new Output() {
            @Override public <T> boolean has(Recipient<T> recipient) { return false; }
            @Override public boolean has(String identifier) { return false; }
            @Override public <T> T get(Recipient<T> recipient) { return null; }
            @Override public <T> T get(String identifier, Class<T> type) { return null; }
            @Override public Object get(String identifier) { return null; }
            @Override public Instant startTime() { return start; }
            @Override public Instant endTime() { return end; }
        };
        return output.elapsedTimeString();
    }
}
