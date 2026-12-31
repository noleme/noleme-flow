package com.noleme.flow.contract;

import com.noleme.flow.compiler.FlowRuntime;
import com.noleme.flow.compiler.RunException;
import com.noleme.flow.compiler.RunningFlow;
import com.noleme.flow.io.input.Input;
import com.noleme.flow.io.output.Output;
import com.noleme.flow.listener.FlowEvent;
import com.noleme.flow.listener.FlowListener;
import com.noleme.flow.listener.FlowRun;
import org.junit.jupiter.api.Assertions;

import java.time.Duration;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;

/**
 * Checks what any run has to tell. A run ignores what its listener throws, so it is told once the run is over.
 */
final class CheckingListener implements FlowListener
{
    private final boolean isParallel;
    private final Set<FlowRun> running = ConcurrentHashMap.newKeySet();
    private final Queue<String> problems = new ConcurrentLinkedQueue<>();

    private CheckingListener(boolean isParallel)
    {
        this.isParallel = isParallel;
    }

    /**
     * @return a runtime whose runs fail if they tell something wrong
     */
    static FlowRuntime watching(boolean isParallel, Function<FlowListener, FlowRuntime> create)
    {
        var listener = new CheckingListener(isParallel);
        var runtime = create.apply(listener);
        return new FlowRuntime() {
            @Override
            public Output run(Input input) throws RunException
            {
                try {
                    return runtime.run(input);
                }
                finally {
                    listener.assertNoProblem();
                }
            }

            @Override
            public RunningFlow start(Input input)
            {
                return new Checked(runtime.start(input), listener);
            }
        };
    }

    private void assertNoProblem()
    {
        Assertions.assertEquals("[]", this.problems.toString());
    }

    private record Checked(RunningFlow run, CheckingListener listener) implements RunningFlow
    {
        @Override
        public void end()
        {
            this.run.end();
        }

        @Override
        public boolean end(Duration atMost)
        {
            return this.run.end(atMost);
        }

        @Override
        public void interrupt()
        {
            this.run.interrupt();
        }

        @Override
        public Output output() throws RunException, InterruptedException
        {
            try {
                return this.run.output();
            }
            finally {
                this.listener.assertNoProblem();
            }
        }
    }

    @Override
    public void on(FlowEvent event)
    {
        try {
            this.check(event);
        }
        catch (Throwable e) {
            this.problems.add(event + ": " + e);
        }
    }

    private void check(FlowEvent event)
    {
        var run = event.run();
        switch (event) {
            case FlowEvent.RunStarted _ -> this.expect(this.running.add(run), "a run starts once");
            case FlowEvent.StepRan(_, var step, var waited, var took, var ending, var error) -> {
                this.expect(this.running.contains(run), "steps run between the start and the end of their run");
                this.expect(run.steps().contains(step), "a run knows its steps");
                this.expect(waited.isPresent() == this.isParallel, "only a parallel run makes steps wait");
                this.expect(!took.isNegative() && waited.stream().noneMatch(wait -> wait.isNegative()), "time goes forward");
                this.expect(ending != FlowEvent.Ending.FAILED || error.isPresent(), "a failure has an error");
                this.expect(ending == FlowEvent.Ending.FAILED || ending == FlowEvent.Ending.INTERRUPTED || error.isEmpty(), "a success has none");
            }
            case FlowEvent.ItemMissed(_, var step, _) -> {
                this.expect(this.running.contains(run), "items are missed between the start and the end of their run");
                this.expect(run.steps().contains(step), "a run knows its steps");
            }
            case FlowEvent.RunEnded(_, _, var error) -> {
                this.expect(this.running.remove(run), "a run ends once");
                this.checkEnd(run, error);
            }
        }
    }

    private void checkEnd(FlowRun run, Optional<Throwable> error)
    {
        for (var step : run.steps())
        {
            var state = run.state(step);
            this.expect(state.values() >= 0 && state.waitingItems() >= 0, step + " doesn't let go of more than it had");
            if (error.isEmpty())
                this.expect(state.runningItems() == 0 && state.waitingItems() == 0, step + " has items left: " + state);
        }
    }

    private void expect(boolean holds, String expectation)
    {
        if (!holds)
            this.problems.add(expectation);
    }
}
