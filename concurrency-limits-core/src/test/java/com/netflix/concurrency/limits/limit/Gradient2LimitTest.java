package com.netflix.concurrency.limits.limit;

import com.netflix.concurrency.limits.MetricIds;
import com.netflix.concurrency.limits.MetricRegistry;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class Gradient2LimitTest {
    private static Gradient2Limit create() {
        return Gradient2Limit.newBuilder()
                .initialLimit(50)
                .minLimit(1)
                .maxConcurrency(200)
                .build();
    }

    private static long ms(long n) {
        return TimeUnit.MILLISECONDS.toNanos(n);
    }

    @Test
    public void dropReducesLimit() {
        Gradient2Limit limit = create();
        // Two successes leave the estimate at 51.6 (shown as 51)
        limit.onSample(0, ms(10), 50, false);
        limit.onSample(0, ms(10), 50, false);
        Assert.assertEquals(51, limit.getLimit());
        // A fast failure reported as a drop, such as a rejection: 51.6 * 0.9 = 46.44
        limit.onSample(0, ms(1), 50, true);
        Assert.assertEquals(46, limit.getLimit());
    }

    @Test
    public void dropReducesLimitWhenAppLimited() {
        Gradient2Limit limit = create();
        limit.onSample(0, ms(10), 50, false);
        int before = limit.getLimit();
        limit.onSample(0, ms(1), 2, true);
        Assert.assertTrue(limit.getLimit() < before);
    }

    @Test
    public void droppedSampleStaysOutOfLongRtt() {
        Gradient2Limit limit = create();
        limit.onSample(0, ms(10), 50, false);
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
        limit.onSample(0, ms(1), 50, true);
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
    }

    @Test
    public void repeatedDropsNeverRaiseTheLimitAndStopAtTheMinimum() {
        Gradient2Limit limit = Gradient2Limit.newBuilder()
                .initialLimit(100)
                .minLimit(20)
                .maxConcurrency(200)
                .build();
        for (int i = 0; i < 20; i++) {
            limit.onSample(0, ms(10), limit.getLimit(), false);
        }
        int previous = limit.getLimit();
        for (int i = 0; i < 100; i++) {
            limit.onSample(0, ms(1), limit.getLimit(), true);
            Assert.assertTrue("a drop must not raise the limit", limit.getLimit() <= previous);
            previous = limit.getLimit();
        }
        Assert.assertEquals(20, limit.getLimit());
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
    }

    @Test
    public void dropBeforeAnySuccessReportsNoLongRtt() {
        List<Double> longRtts = new ArrayList<>();
        MetricRegistry registry = new MetricRegistry() {
            @Override
            public SampleListener distribution(String id, String... tagNameValuePairs) {
                if (MetricIds.MIN_RTT_NAME.equals(id)) {
                    return value -> longRtts.add(value.doubleValue());
                }
                return value -> { };
            }
        };
        Gradient2Limit limit = Gradient2Limit.newBuilder()
                .initialLimit(50)
                .minLimit(1)
                .maxConcurrency(200)
                .metricRegistry(registry)
                .build();
        limit.onSample(0, ms(1), 50, true);
        Assert.assertEquals(45, limit.getLimit());
        Assert.assertTrue("no long RTT before the first success", longRtts.isEmpty());

        limit.onSample(0, ms(10), 50, false);
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
        Assert.assertEquals(1, longRtts.size());
        Assert.assertEquals(ms(10), longRtts.get(0), 0.0);
    }

    @Test
    public void windowWithDropsCutsOnceAndKeepsItsRttOut() {
        Gradient2Limit delegate = create();
        WindowedLimit limit = WindowedLimit.newBuilder().build(delegate);

        // The first sample only starts the clock; its window is too small to forward
        limit.onSample(0, ms(10), 50, false);
        // A window of successes sets the long RTT to 10 ms
        for (int i = 1; i <= 10; i++) {
            limit.onSample(ms(i * 50), ms(10), 50, false);
        }
        limit.onSample(ms(1100), ms(10), 50, false);
        Assert.assertEquals(10, delegate.getRttNoLoad(TimeUnit.MILLISECONDS));
        int before = delegate.getLimit();

        // The next window holds three fast drops among successes
        for (int i = 1; i <= 9; i++) {
            limit.onSample(ms(1100 + i * 50), ms(10), 50, false);
        }
        for (int i = 1; i <= 3; i++) {
            limit.onSample(ms(1600 + i * 50), ms(1), 50, true);
        }
        limit.onSample(ms(2300), ms(10), 50, false);

        int after = delegate.getLimit();
        Assert.assertTrue("the window's drop cuts the limit", after < before);
        Assert.assertTrue("one cut per window, not one per drop", after >= (int) (before * 0.9) - 1);
        Assert.assertEquals(10, delegate.getRttNoLoad(TimeUnit.MILLISECONDS));
    }

    @Test
    public void backoffRatioOfOneLeavesTheLimitOnADrop() {
        Gradient2Limit limit = Gradient2Limit.newBuilder()
                .initialLimit(50)
                .minLimit(1)
                .maxConcurrency(200)
                .backoffRatio(1.0)
                .build();
        limit.onSample(0, ms(10), 50, false);
        int before = limit.getLimit();
        limit.onSample(0, ms(1), 50, true);
        Assert.assertEquals(before, limit.getLimit());
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
    }

    @Test
    public void backoffRatioIsConfigurable() {
        Gradient2Limit limit = Gradient2Limit.newBuilder()
                .initialLimit(100)
                .minLimit(1)
                .maxConcurrency(200)
                .backoffRatio(0.5)
                .build();
        limit.onSample(0, ms(10), 100, true);
        Assert.assertEquals(50, limit.getLimit());
    }

    @Test(expected = IllegalArgumentException.class)
    public void backoffRatioOutOfRangeIsRefused() {
        Gradient2Limit.newBuilder().backoffRatio(0.4);
    }
}
