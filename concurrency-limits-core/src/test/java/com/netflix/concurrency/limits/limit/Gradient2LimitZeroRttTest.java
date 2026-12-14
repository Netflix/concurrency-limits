package com.netflix.concurrency.limits.limit;

import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.limiter.SimpleLimiter;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class Gradient2LimitZeroRttTest {
    private static final long NORMAL_RTT = TimeUnit.MILLISECONDS.toNanos(10);

    /**
     * Samples from a busy caller: inflight follows the limit, so the limiter is never app limited.
     */
    private static void normalSamples(Gradient2Limit limit, int count) {
        for (int i = 0; i < count; i++) {
            limit.onSample(0, NORMAL_RTT, limit.getLimit(), false);
        }
    }

    @Test
    public void firstSampleWithZeroRttDoesNotZeroTheLimit() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        Gradient2Limit control = Gradient2Limit.newDefault();

        limit.onSample(0, 0, limit.getLimit(), false);
        Assert.assertEquals(20, limit.getLimit());

        normalSamples(limit, 1000);
        normalSamples(control, 1000);

        Assert.assertEquals(200, control.getLimit());
        Assert.assertEquals(control.getLimit(), limit.getLimit());
    }

    @Test
    public void zeroRttWhileAppLimitedDoesNotZeroTheLimitLater() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        Gradient2Limit control = Gradient2Limit.newDefault();

        // App limited: the limit is not recalculated for these
        for (int i = 0; i < 5; i++) {
            limit.onSample(0, 0, 1, false);
        }
        Assert.assertEquals(20, limit.getLimit());

        // No longer app limited, and the RTT still reads zero
        limit.onSample(0, 0, limit.getLimit(), false);
        Assert.assertEquals(20, limit.getLimit());

        normalSamples(limit, 1000);
        normalSamples(control, 1000);

        Assert.assertEquals(control.getLimit(), limit.getLimit());
    }

    @Test
    public void nonPositiveRttSamplesAreSkipped() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        Gradient2Limit control = Gradient2Limit.newDefault();

        long[] skipped = {0, -1, -NORMAL_RTT, Long.MIN_VALUE};
        for (int i = 0; i < 1000; i++) {
            limit.onSample(0, skipped[i % skipped.length], limit.getLimit(), false);
            limit.onSample(0, NORMAL_RTT, limit.getLimit(), false);
            control.onSample(0, NORMAL_RTT, control.getLimit(), false);

            Assert.assertEquals(control.getLimit(), limit.getLimit());
            Assert.assertEquals(control.getRttNoLoad(TimeUnit.NANOSECONDS), limit.getRttNoLoad(TimeUnit.NANOSECONDS));
            Assert.assertEquals(NORMAL_RTT, limit.getLastRtt(TimeUnit.NANOSECONDS));
        }
        Assert.assertEquals(200, limit.getLimit());
    }

    @Test
    public void limiterKeepsAdmittingAfterTheClockDidNotAdvance() {
        AtomicLong clock = new AtomicLong(1);
        SimpleLimiter<Void> limiter = SimpleLimiter.newBuilder()
                .limit(Gradient2Limit.newBuilder().initialLimit(2).minLimit(2).build())
                .nanoClock(clock::get)
                .build();

        // The clock reads the same when each call starts and ends
        for (int i = 0; i < 10; i++) {
            Optional<Limiter.Listener> listener = limiter.acquire(null);
            Assert.assertTrue("call " + i + " rejected, limit=" + limiter.getLimit(), listener.isPresent());
            listener.get().onSuccess();
        }
        Assert.assertEquals(2, limiter.getLimit());

        // The clock advances again
        for (int i = 0; i < 100; i++) {
            Optional<Limiter.Listener> listener = limiter.acquire(null);
            Assert.assertTrue("call " + i + " rejected, limit=" + limiter.getLimit(), listener.isPresent());
            clock.addAndGet(NORMAL_RTT);
            listener.get().onSuccess();
        }
        Assert.assertEquals(2, limiter.getLimit());
    }
}
