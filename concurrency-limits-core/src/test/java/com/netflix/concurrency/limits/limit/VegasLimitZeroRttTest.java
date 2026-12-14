package com.netflix.concurrency.limits.limit;

import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.limiter.SimpleLimiter;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class VegasLimitZeroRttTest {
    private static VegasLimit create() {
        return VegasLimit.newBuilder()
                .initialLimit(10)
                .maxConcurrency(20)
                .build();
    }

    @Test
    public void zeroAndNegativeRttSamplesAreSkipped() {
        VegasLimit limit = create();
        VegasLimit control = create();

        long[] rtts = {10, 0, 12, -5, 10, 0, 0, 14, 10, -1, 11};
        for (long ms : rtts) {
            limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(ms), 10, false);
            if (ms > 0) {
                control.onSample(0, TimeUnit.MILLISECONDS.toNanos(ms), 10, false);
            }
            Assert.assertEquals(control.toString(), limit.toString());
        }
    }

    @Test
    public void defaultLimiterKeepsAdmittingWhenTheClockDoesNotAdvance() {
        // SimpleLimiter's default limit is VegasLimit.  A clock that reads the same value at the start and the
        // end of a call (a coarse clock, a cached clock, a test clock) gives an RTT of 0.
        AtomicLong clock = new AtomicLong(1);
        SimpleLimiter<Void> limiter = SimpleLimiter.newBuilder()
                .nanoClock(clock::get)
                .build();
        int limitBefore = limiter.getLimit();
        int thrown = 0;

        for (int i = 0; i < 2 * limitBefore; i++) {
            Optional<Limiter.Listener> listener = limiter.acquire(null);
            Assert.assertTrue("call " + i + " rejected", listener.isPresent());
            try {
                if (i % 2 == 0) {
                    listener.get().onSuccess();
                } else {
                    listener.get().onDropped();
                }
            } catch (RuntimeException e) {
                thrown++;
            }
        }

        for (int i = 0; i < 1000; i++) {
            clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(10));
            Optional<Limiter.Listener> listener = limiter.acquire(null);
            Assert.assertTrue("call " + i + " rejected after the clock moved", listener.isPresent());
            listener.get().onIgnore();
        }
        Assert.assertEquals(limitBefore, limiter.getLimit());
        Assert.assertEquals(0, limiter.getInflight());
        Assert.assertEquals(0, thrown);
    }
}
