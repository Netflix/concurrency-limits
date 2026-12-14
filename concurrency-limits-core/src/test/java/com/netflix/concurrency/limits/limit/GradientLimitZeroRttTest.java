package com.netflix.concurrency.limits.limit;

import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.limiter.SimpleLimiter;
import org.junit.Assert;
import org.junit.Test;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class GradientLimitZeroRttTest {
    private static final long NORMAL_RTT = TimeUnit.MILLISECONDS.toNanos(10);

    /**
     * Probing is random, so it is turned off (-1) to compare a limit with a control that saw the same normal samples.
     */
    private static GradientLimit create() {
        return GradientLimit.newBuilder()
                .probeInterval(-1)
                .build();
    }

    @Test
    public void firstSampleWithZeroRttDoesNotZeroTheLimit() {
        GradientLimit limit = create();
        GradientLimit control = create();

        limit.onSample(0, 0, limit.getLimit(), false);
        Assert.assertEquals(50, limit.getLimit());

        for (int i = 0; i < 1000; i++) {
            limit.onSample(0, NORMAL_RTT, limit.getLimit(), false);
            control.onSample(0, NORMAL_RTT, control.getLimit(), false);
        }

        Assert.assertTrue("limit=" + control.getLimit(), control.getLimit() > 50);
        Assert.assertEquals(control.getLimit(), limit.getLimit());
    }

    @Test
    public void laterSampleWithZeroRttDoesNotZeroTheLimit() {
        GradientLimit limit = create();
        GradientLimit control = create();

        for (int i = 0; i < 100; i++) {
            limit.onSample(0, NORMAL_RTT, limit.getLimit(), false);
            control.onSample(0, NORMAL_RTT, control.getLimit(), false);
        }
        Assert.assertEquals(control.getLimit(), limit.getLimit());

        limit.onSample(0, 0, limit.getLimit(), false);

        Assert.assertEquals(control.getLimit(), limit.getLimit());
        Assert.assertEquals(NORMAL_RTT, limit.getRttNoLoad(TimeUnit.NANOSECONDS));
        Assert.assertEquals(NORMAL_RTT, limit.getLastRtt(TimeUnit.NANOSECONDS));
    }

    @Test
    public void nonPositiveRttSamplesAreSkipped() {
        GradientLimit limit = create();
        GradientLimit control = create();

        long[] skipped = {0, -1, -NORMAL_RTT, Long.MIN_VALUE};
        for (int i = 0; i < 1000; i++) {
            limit.onSample(0, skipped[i % skipped.length], limit.getLimit(), false);
            limit.onSample(0, NORMAL_RTT, limit.getLimit(), false);
            control.onSample(0, NORMAL_RTT, control.getLimit(), false);

            Assert.assertEquals(control.getLimit(), limit.getLimit());
            Assert.assertEquals(control.getRttNoLoad(TimeUnit.NANOSECONDS), limit.getRttNoLoad(TimeUnit.NANOSECONDS));
            Assert.assertEquals(NORMAL_RTT, limit.getLastRtt(TimeUnit.NANOSECONDS));
        }
    }

    @Test
    public void limiterKeepsAdmittingAfterTheClockDidNotAdvance() {
        AtomicLong clock = new AtomicLong(1);
        SimpleLimiter<Void> limiter = SimpleLimiter.newBuilder()
                .limit(GradientLimit.newBuilder().initialLimit(2).build())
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
    }
}
