package com.noleme.flow.impl.parallel;

import com.noleme.flow.internal.execution.Outcome;
import com.noleme.flow.internal.execution.Scope;
import com.noleme.flow.internal.execution.Slot;
import com.noleme.flow.internal.model.NodeId;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

class ReportsTest
{
    private static final Slot SLOT = new Slot(new NodeId("step", Optional.of("step"), "step"), Scope.ROOT);

    /* The loop may fail as it takes one, which then comes again */
    @Test
    void testAReportIsTheNextOneUntilItIsRemoved() throws Exception
    {
        var reports = new Reports();
        reports.post(reporter(1));
        reports.post(reporter(2));

        Assertions.assertEquals(1, next(reports));
        Assertions.assertEquals(1, next(reports));
        reports.remove();
        reports.post(reporter(3));
        Assertions.assertEquals(2, next(reports));
        reports.remove();
        Assertions.assertFalse(reports.isEmpty());
        Assertions.assertEquals(3, next(reports));
        reports.remove();
        Assertions.assertTrue(reports.isEmpty());
    }

    /* The run stops as soon as its caller asks for it, however fast the reports come */
    @Test
    void testAnInterruptComesBeforeAnyReport() throws Exception
    {
        var reports = new Reports();
        reports.post(reporter(1));
        Thread.currentThread().interrupt();

        Assertions.assertThrows(InterruptedException.class, () -> next(reports));
        Assertions.assertEquals(1, next(reports));
    }

    /* Each comes once, and those of a thread in the order it posted them. The loop goes to sleep between them, and is woken up */
    @Test
    void testManyThreads() throws Exception
    {
        var reports = new Reports();
        int threads = 8, each = 20_000;
        for (int thread = 0; thread < threads; thread++)
        {
            int from = thread * each;
            Thread.startVirtualThread(() -> {
                for (int i = from; i < from + each; i++)
                {
                    reports.post(reporter(i));
                    if (i % 100 == 0)
                        Thread.yield();
                }
            });
        }

        var taken = new HashMap<Integer, List<Integer>>();
        for (int i = 0; i < threads * each; i++)
        {
            int value = next(reports);
            taken.computeIfAbsent(value / each, _ -> new ArrayList<>()).add(value % each);
            reports.remove();
        }

        Assertions.assertTrue(reports.isEmpty());
        for (List<Integer> values : taken.values())
        {
            Assertions.assertEquals(each, values.size());
            Assertions.assertEquals(values.stream().sorted().toList(), values);
        }
    }

    private static int next(Reports reports) throws InterruptedException
    {
        while (true)
        {
            var report = reports.next(false);
            if (report.isPresent() && report.get() instanceof Report.Ran(Outcome.Completed(_, var value), _))
                return (int) value;
        }
    }

    private static Reports.Reporter reporter(int value)
    {
        return new Reports.Reporter() {
            @Override
            Report report()
            {
                return new Report.Ran(new Outcome.Completed(SLOT, value), 0);
            }
        };
    }
}
