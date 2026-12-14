package com.netflix.concurrency.limits.limit;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

public class Gradient2LimitFastSampleTest {
    private static void sample(Gradient2Limit limit, long rttMillis) {
        limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(rttMillis), limit.getLimit(), false);
    }

    @Test
    public void occasionalFastSamplesDoNotPullTheLongRttBelowTheAverage() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        // A healthy, fully loaded service: every tenth sample is 4 ms and the next one 16 ms, the rest 10 ms (mean 10 ms)
        for (int i = 0; i < 20_000; i++) {
            sample(limit, i % 10 == 0 ? 4 : i % 10 == 1 ? 16 : 10);
        }
        long longRttMicros = limit.getRttNoLoad(TimeUnit.MICROSECONDS);
        Assert.assertTrue("long RTT " + longRttMicros + " us", longRttMicros > 9_500 && longRttMicros < 10_500);
        Assert.assertEquals(200, limit.getLimit());
    }

    @Test
    public void longRttStillFallsQuicklyAfterLatencyDrops() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        for (int i = 0; i < 1000; i++) {
            sample(limit, 50);
        }
        for (int i = 0; i < 100; i++) {
            sample(limit, 10);
        }
        // Exponential smoothing alone would still be at 38 ms
        Assert.assertTrue(limit.getRttNoLoad(TimeUnit.MILLISECONDS) < 20);
    }

    @Test
    public void longRttIsCutFromTheTenthFastSampleInARow() {
        Gradient2Limit limit = Gradient2Limit.newDefault();
        for (int i = 0; i < 100; i++) {
            sample(limit, 10);
        }
        for (int i = 0; i < 9; i++) {
            sample(limit, 4);
        }
        long afterNine = limit.getRttNoLoad(TimeUnit.MICROSECONDS);
        Assert.assertTrue("after nine: " + afterNine + " us", afterNine > 9_800);
        sample(limit, 4);
        long afterTen = limit.getRttNoLoad(TimeUnit.MICROSECONDS);
        Assert.assertTrue("after ten: " + afterTen + " us", afterTen < 9_500);
    }
}
