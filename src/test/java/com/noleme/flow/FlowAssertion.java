package com.noleme.flow;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread-safe, so that parallel runtimes can activate it from several workers at once.
 *
 * @author Pierre Lecerf (plecerf@lumiomedical.com)
 * Created on 2020/03/10
 */
public class FlowAssertion
{
    private final AtomicInteger activationCount = new AtomicInteger();

    public boolean isActivated()
    {
        return this.activationCount.get() > 0;
    }

    public int getActivationCount()
    {
        return this.activationCount.get();
    }

    public FlowAssertion activate()
    {
        this.activationCount.incrementAndGet();
        return this;
    }
}
