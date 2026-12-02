package com.netflix.concurrency.limits.limit;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

public class GradientLimitTest {
    private static GradientLimit create() {
        return GradientLimit.newBuilder()
                .initialLimit(20)
                .minLimit(1)
                .maxConcurrency(100)
                .build();
    }

    @Test
    public void droppedSampleDoesNotSetNoLoadRtt() {
        GradientLimit limit = create();
        limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(10), 20, false);
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
        limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(1), 20, true);
        Assert.assertEquals(10, limit.getRttNoLoad(TimeUnit.MILLISECONDS));
    }

    @Test
    public void droppedSampleStillReducesLimit() {
        GradientLimit limit = create();
        limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(10), 20, false);
        int before = limit.getLimit();
        limit.onSample(0, TimeUnit.MILLISECONDS.toNanos(1), 20, true);
        Assert.assertTrue(limit.getLimit() < before);
    }
}
