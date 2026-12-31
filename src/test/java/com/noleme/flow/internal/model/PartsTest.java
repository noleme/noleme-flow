package com.noleme.flow.internal.model;

import com.noleme.flow.Flow;
import com.noleme.flow.Window;
import com.noleme.flow.actor.generator.Next;
import com.noleme.flow.internal.compiler.Compiler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Splitting a flow into independent parts.
 */
class PartsTest
{
    /* No step waits for the streams given to until(…) and soFar(…): they only belong to the same part because they are related */
    @Test
    void testStreamsThatOnlyEndOrReadOthersAreInTheirPart()
    {
        var commands = Flow.<Integer>stream(() -> Next::end).name("commands");
        var rates = Flow.<Integer>stream(() -> Next::end).name("rates");
        var orders = Flow.<Integer>stream(() -> Next::end).name("orders")
            .until(commands, _ -> true)
            .join(Window.soFar(rates), (order, _) -> order).name("priced")
            .stream(_ -> Next::end).name("lines")
            .sink(_ -> {}).name("save")
        ;
        var mails = Flow.from(() -> 1).name("mails").sink(_ -> {}).name("send");
        var flow = Compiler.compile(List.of(orders, mails));

        var parts = flow.parts();
        Assertions.assertEquals(flow.steps().keySet(), parts.keySet());
        var names = parts.keySet().stream()
            .collect(Collectors.groupingBy(parts::get, Collectors.mapping(id -> id.name().orElse(""), Collectors.toSet())))
            .values().stream()
            .sorted((one, other) -> other.size() - one.size())
            .toList()
        ;
        Assertions.assertEquals(2, names.size(), names::toString);
        Assertions.assertTrue(names.getFirst().containsAll(Set.of("commands", "rates", "orders", "priced", "lines", "save")), names::toString);
        Assertions.assertEquals(Set.of("mails", "send"), names.getLast());
    }
}
