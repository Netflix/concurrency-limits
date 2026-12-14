package com.netflix.concurrency.limits.limiter;

import com.netflix.concurrency.limits.Limit;
import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.executors.BlockingAdaptiveExecutor;
import org.junit.Assert;
import org.junit.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * A limit algorithm that throws from onSample must not take the limiter's slot with it: the call is over, and the
 * slot is released after the sample is taken.
 */
public class ThrowingLimitTest {

    private static final class ThrowingLimit implements Limit {
        private final int limit;
        final AtomicInteger samples = new AtomicInteger();

        ThrowingLimit(int limit) {
            this.limit = limit;
        }

        @Override
        public int getLimit() {
            return limit;
        }

        @Override
        public void notifyOnChange(Consumer<Integer> consumer) {
        }

        @Override
        public void onSample(long startTime, long rtt, int inflight, boolean didDrop) {
            samples.incrementAndGet();
            throw new IllegalStateException("limit failed");
        }
    }

    private static int acquireAll(Limiter<String> limiter, String context, int max) {
        List<Limiter.Listener> held = new ArrayList<>();
        for (int i = 0; i < max; i++) {
            Optional<Limiter.Listener> listener = limiter.acquire(context);
            if (!listener.isPresent()) {
                break;
            }
            held.add(listener.get());
        }
        held.forEach(Limiter.Listener::onIgnore);
        return held.size();
    }

    /** Completes a call the way a caller that catches the exception would, and counts what reached it. */
    private static int complete(Limiter.Listener listener, boolean drop) {
        try {
            if (drop) {
                listener.onDropped();
            } else {
                listener.onSuccess();
            }
            return 0;
        } catch (RuntimeException e) {
            return 1;
        }
    }

    @Test
    public void simpleLimiterReleasesWhenTheLimitThrows() {
        ThrowingLimit limit = new ThrowingLimit(5);
        SimpleLimiter<String> limiter = SimpleLimiter.newBuilder().limit(limit).build();

        int thrown = 0;
        for (int i = 0; i < 10; i++) {
            Optional<Limiter.Listener> listener = limiter.acquire("a");
            if (listener.isPresent()) {
                thrown += complete(listener.get(), i % 2 == 1);
            }
        }

        Assert.assertEquals(5, acquireAll(limiter, "a", 100));
        Assert.assertEquals(10, limit.samples.get());
        Assert.assertEquals(0, limiter.getInflight());
        Assert.assertEquals(0, thrown);
    }

    @Test
    public void partitionedLimiterReleasesThePartitionWhenTheLimitThrows() {
        AbstractPartitionedLimiter<String> limiter = (AbstractPartitionedLimiter<String>) AbstractPartitionedLimiterTest.TestPartitionedLimiter.newBuilder()
                .limit(new ThrowingLimit(10))
                .partitionResolver(s -> s)
                .partition("a", 0.5)
                .partition("b", 0.5)
                .build();

        int thrown = 0;
        for (int i = 0; i < 5; i++) {
            thrown += complete(limiter.acquire("a").get(), false);
        }

        Assert.assertEquals(0, limiter.getPartition("a").getInflight());
        Assert.assertEquals(0, limiter.getInflight());
        Assert.assertEquals(0, thrown);
    }

    @Test
    public void blockingLimiterWakesAWaiterWhenTheLimitThrows() throws Exception {
        assertWaiterIsWoken(BlockingLimiter.wrap(
                SimpleLimiter.newBuilder().limit(new ThrowingLimit(1)).build(),
                Duration.ofSeconds(5)));
    }

    @Test
    public void lifoBlockingLimiterWakesAWaiterWhenTheLimitThrows() throws Exception {
        assertWaiterIsWoken(LifoBlockingLimiter.newBuilder(
                        SimpleLimiter.newBuilder().limit(new ThrowingLimit(1)).<String>build())
                .backlogTimeout(5, TimeUnit.SECONDS)
                .build());
    }

    private static void assertWaiterIsWoken(Limiter<String> limiter) throws Exception {
        Limiter.Listener first = limiter.acquire("a").get();

        CountDownLatch acquired = new CountDownLatch(1);
        Thread waiter = new Thread(() -> limiter.acquire("a").ifPresent(listener -> {
            acquired.countDown();
            listener.onIgnore();
        }));
        waiter.start();
        // Give the waiter time to block on the limiter; the assertion below holds whether or not it has.
        Thread.sleep(100);

        complete(first, false);
        Assert.assertTrue("the waiter was not handed the released slot", acquired.await(4, TimeUnit.SECONDS));
        waiter.join();
    }

    @Test
    public void executorKeepsCountsWhenTheLimitThrows() throws Exception {
        SimpleLimiter<Void> limiter = SimpleLimiter.newBuilder().limit(new ThrowingLimit(5)).build();
        BlockingAdaptiveExecutor executor = BlockingAdaptiveExecutor.newBuilder()
                .limiter(limiter)
                .executor(Runnable::run)
                .build();

        for (int i = 0; i < 20; i++) {
            executor.execute(() -> { });
        }

        Assert.assertEquals(0, limiter.getInflight());
        List<Limiter.Listener> held = new ArrayList<>();
        Optional<Limiter.Listener> listener;
        while ((listener = limiter.acquire(null)).isPresent() && held.size() < 100) {
            held.add(listener.get());
        }
        Assert.assertEquals(5, held.size());
        held.forEach(Limiter.Listener::onIgnore);
    }
}
