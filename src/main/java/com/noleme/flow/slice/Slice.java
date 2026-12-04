package com.noleme.flow.slice;

import com.noleme.flow.FlowOut;
import com.noleme.flow.annotation.Experimental;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A reusable fragment of a flow: given the nodes it is applied to, it binds new nodes to them, and returns the nodes the
 * rest of the flow goes on from.
 * <p>
 * A slice exists in the definition only: applying it creates ordinary nodes, at once, which compile and run like any
 * other. It takes and returns whatever it declares:
 * <ul>
 *     <li>a single node: {@code Slice<FlowOut<I>, FlowOut<O>>}, applied with {@link FlowOut#pipe(Slice)}, or
 *     {@code Slice<FlowOut<I>, Sink<I>>}, applied with {@link FlowOut#sink(Slice)};</li>
 *     <li>several nodes: a record with one component per node, given to {@link #apply};</li>
 *     <li>{@code Void}, for a slice with no input, applied with {@code Flow.from(slice)}.</li>
 * </ul>
 * Create one from a lambda with {@link #of(Function)}, or extend this class for a slice with settings of its own. It isn't
 * a functional interface, since a lambda given to {@code pipe} would then be either a slice or a transformer.
 *
 * @param <I> what the slice is applied to
 * @param <O> what it returns
 */
@Experimental
public abstract class Slice<I, O>
{
    private final Optional<String> name;

    protected Slice()
    {
        this(Optional.empty());
    }

    /**
     * @param name what to call the slice in error messages, which tell which slice created a node
     */
    protected Slice(String name)
    {
        this(Optional.of(name));
    }

    private Slice(Optional<String> name)
    {
        this.name = name;
    }

    /**
     * Binds the slice's nodes to its inputs. Called once each time the slice is applied.
     */
    protected abstract O define(I inputs);

    /**
     * Applies the slice: creates its nodes now, bound to {@code inputs}.
     *
     * @param inputs the node, or the record of nodes, to apply the slice to
     * @return what the slice returns: the node, or the record of nodes, to go on from
     */
    public final O apply(I inputs)
    {
        return SliceApplication.run(this.name, () -> this.define(inputs));
    }

    public static <I, O> Slice<I, O> of(Function<I, O> definition)
    {
        return new Defined<>(Optional.empty(), definition);
    }

    /**
     * @param name what to call the slice in error messages, which tell which slice created a node
     */
    public static <I, O> Slice<I, O> of(String name, Function<I, O> definition)
    {
        return new Defined<>(Optional.of(name), definition);
    }

    /**
     * Creates a slice with no input, for {@code Flow.from(slice)}.
     */
    public static <O> Slice<Void, O> of(Supplier<O> definition)
    {
        Objects.requireNonNull(definition, "definition cannot be null");
        return new Defined<>(Optional.empty(), _ -> definition.get());
    }

    /**
     * Creates a slice with no input, for {@code Flow.from(slice)}.
     *
     * @param name what to call the slice in error messages, which tell which slice created a node
     */
    public static <O> Slice<Void, O> of(String name, Supplier<O> definition)
    {
        Objects.requireNonNull(definition, "definition cannot be null");
        return new Defined<>(Optional.of(name), _ -> definition.get());
    }

    private static final class Defined<I, O> extends Slice<I, O>
    {
        private final Function<I, O> definition;

        Defined(Optional<String> name, Function<I, O> definition)
        {
            super(name);
            this.definition = Objects.requireNonNull(definition, "definition cannot be null");
        }

        @Override
        protected O define(I inputs)
        {
            return this.definition.apply(inputs);
        }
    }
}
