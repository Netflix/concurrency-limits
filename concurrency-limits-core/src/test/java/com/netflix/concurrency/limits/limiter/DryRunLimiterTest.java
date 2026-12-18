package com.netflix.concurrency.limits.limiter;

import com.netflix.concurrency.limits.Limiter.Listener;
import com.netflix.concurrency.limits.MetricIds;
import com.netflix.concurrency.limits.MetricRegistry;
import com.netflix.concurrency.limits.limit.AbstractLimit;
import com.netflix.concurrency.limits.limit.FixedLimit;
import com.netflix.concurrency.limits.limit.SettableLimit;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

public class DryRunLimiterTest {
    private static final String NAME = "dry-run-test";

    @Test
    public void admitsOverLimitAndRecordsActualSamples() {
        RecordingRegistry metrics = new RecordingRegistry();
        RecordingLimit limit = new RecordingLimit(1);
        AtomicLong clock = new AtomicLong(100);
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .named(NAME)
                .metricRegistry(metrics)
                .nanoClock(clock::get)
                .limit(limit)
                .build();

        Listener first = limiter.acquire("request").get();
        clock.set(110);
        Listener second = limiter.acquire("request").get();
        clock.set(120);
        Listener third = limiter.acquire("request").get();

        Assert.assertEquals(3, limiter.getInflight());
        Assert.assertEquals(2, metrics.wouldReject());
        Assert.assertEquals(0, metrics.outcome("rejected"));
        Assert.assertEquals(Arrays.asList(1L, 2L, 3L), metrics.inflightSamples);
        Assert.assertTrue(limit.rtts.isEmpty());

        clock.set(150);
        second.onSuccess();
        clock.set(160);
        third.onDropped();
        first.onIgnore();

        Assert.assertEquals(0, limiter.getInflight());
        Assert.assertEquals(2, metrics.wouldReject());
        Assert.assertEquals(1, metrics.outcome("success"));
        Assert.assertEquals(1, metrics.outcome("dropped"));
        Assert.assertEquals(1, metrics.outcome("ignored"));
        Assert.assertEquals(Arrays.asList(40L, 40L), limit.rtts);
        Assert.assertEquals(Arrays.asList(2, 3), limit.inflights);
        Assert.assertEquals(Arrays.asList(false, true), limit.drops);
    }

    @Test
    public void usesCurrentLimitAndNeverEnforcesIt() {
        RecordingRegistry metrics = new RecordingRegistry();
        SettableLimit limit = SettableLimit.startingAt(2);
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .named(NAME).metricRegistry(metrics).limit(limit).build();

        Listener first = limiter.acquire("request").get();
        limit.setLimit(1);
        Listener second = limiter.acquire("request").get();
        Assert.assertEquals(1, metrics.wouldReject());

        limit.setLimit(3);
        Listener third = limiter.acquire("request").get();
        Assert.assertEquals(1, metrics.wouldReject());
        Assert.assertEquals(3, limiter.getInflight());

        first.onIgnore();
        second.onIgnore();
        third.onIgnore();
        Assert.assertEquals(0, limiter.getInflight());
    }

    @Test
    public void adaptsOnlyFromCompletionNotHypotheticalDenial() {
        RecordingRegistry metrics = new RecordingRegistry();
        AbstractLimit limit = new AbstractLimit(1) {
            @Override
            protected int _update(long start, long rtt, int inflight, boolean didDrop) {
                return didDrop ? 1 : getLimit() + 1;
            }
        };
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .named(NAME).metricRegistry(metrics).limit(limit).build();

        Listener first = limiter.acquire("request").get();
        Listener overflow = limiter.acquire("request").get();
        Assert.assertEquals(1, limiter.getLimit());
        Assert.assertEquals(1, metrics.wouldReject());

        overflow.onSuccess();
        Assert.assertEquals(2, limiter.getLimit());
        first.onDropped();
        Assert.assertEquals(1, limiter.getLimit());
        Assert.assertEquals(0, limiter.getInflight());
    }

    @Test
    public void bypassRemainsExcludedFromObservation() {
        RecordingRegistry metrics = new RecordingRegistry();
        RecordingLimit limit = new RecordingLimit(1);
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .named(NAME).metricRegistry(metrics).limit(limit)
                .bypassLimitResolver("admin"::equals).build();

        Listener first = limiter.acquire("request").get();
        Listener bypass = limiter.acquire("admin").get();
        bypass.onSuccess();
        Assert.assertEquals(1, limiter.getInflight());
        Assert.assertEquals(0, metrics.wouldReject());
        Assert.assertEquals(1, metrics.outcome("bypassed"));
        Assert.assertTrue(limit.rtts.isEmpty());
        first.onIgnore();
        Assert.assertEquals(0, limiter.getInflight());
    }

    @Test
    public void defaultSimpleLimiterStillRejectsAndReleases() {
        RecordingRegistry metrics = new RecordingRegistry();
        SimpleLimiter<String> limiter = SimpleLimiter.newBuilder()
                .named(NAME).metricRegistry(metrics).limit(FixedLimit.of(1)).build();

        Listener first = limiter.acquire("request").get();
        Assert.assertFalse(limiter.acquire("request").isPresent());
        Assert.assertEquals(1, metrics.outcome("rejected"));
        Assert.assertEquals(0, metrics.wouldReject());
        first.onIgnore();
        limiter.acquire("request").get().onSuccess();
        Assert.assertEquals(0, limiter.getInflight());
    }

    @Test
    public void simultaneousAdmissionsCountOnlyOverflowAndFinishOnce() throws Exception {
        int threads = 16;
        int threshold = 3;
        RecordingRegistry metrics = new RecordingRegistry();
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .named(NAME).metricRegistry(metrics).limit(FixedLimit.of(threshold)).build();
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Listener>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    return limiter.acquire("request").get();
                }));
            }
            start.countDown();
            List<Listener> listeners = new ArrayList<>();
            for (Future<Listener> future : futures) {
                listeners.add(future.get(5, TimeUnit.SECONDS));
            }

            Assert.assertEquals(threads, limiter.getInflight());
            Assert.assertEquals(threads - threshold, metrics.wouldReject());

            List<Callable<Void>> completions = new ArrayList<>();
            for (Listener listener : listeners) {
                completions.add(() -> { listener.onSuccess(); return null; });
                completions.add(() -> { listener.onDropped(); return null; });
            }
            for (Future<Void> completion : executor.invokeAll(completions, 5, TimeUnit.SECONDS)) {
                completion.get();
            }
            Assert.assertEquals(0, limiter.getInflight());
            Assert.assertEquals(threads, metrics.outcome("success") + metrics.outcome("dropped"));
            Assert.assertEquals(0, metrics.outcome("rejected"));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void releasesObservationWhenSampleThrows() {
        AbstractLimit limit = new AbstractLimit(1) {
            @Override
            protected int _update(long start, long rtt, int inflight, boolean didDrop) {
                throw new IllegalStateException("sample failed");
            }
        };
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder().limit(limit).build();
        Listener listener = limiter.acquire("request").get();
        try {
            listener.onSuccess();
            Assert.fail("Expected sampling failure");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("sample failed", expected.getMessage());
        }
        listener.onIgnore();
        Assert.assertEquals(0, limiter.getInflight());
    }

    @Test
    public void rollsBackObservationWhenAdmissionMetricThrows() {
        MetricRegistry metrics = new RecordingRegistry() {
            @Override
            public SampleListener distribution(String id, String... tags) {
                return value -> { throw new IllegalStateException("metric failed"); };
            }
        };
        DryRunLimiter<String> limiter = DryRunLimiter.<String>newBuilder()
                .metricRegistry(metrics).limit(FixedLimit.of(1)).build();
        try {
            limiter.acquire("request");
            Assert.fail("Expected metric failure");
        } catch (IllegalStateException expected) {
            Assert.assertEquals("metric failed", expected.getMessage());
        }
        Assert.assertEquals(0, limiter.getInflight());
    }

    private static class RecordingRegistry implements MetricRegistry {
        private final Map<String, AtomicInteger> counters = new ConcurrentHashMap<>();
        private final List<Long> inflightSamples = Collections.synchronizedList(new ArrayList<>());

        @Override
        public Counter counter(String id, String... tags) {
            AtomicInteger counter = counters.computeIfAbsent(key(id, tags), ignored -> new AtomicInteger());
            return counter::incrementAndGet;
        }

        @Override
        public SampleListener distribution(String id, String... tags) {
            return value -> inflightSamples.add(value.longValue());
        }

        @Override
        public void gauge(String id, Supplier<Number> supplier, String... tags) {
        }

        private String key(String id, String... tags) {
            return id + Arrays.toString(tags);
        }

        int wouldReject() {
            return counters.getOrDefault(key(MetricIds.WOULD_REJECT_NAME, "id", NAME), new AtomicInteger()).get();
        }

        int outcome(String status) {
            return counters.getOrDefault(key(MetricIds.CALL_NAME, "id", NAME, "status", status), new AtomicInteger()).get();
        }
    }

    private static final class RecordingLimit extends AbstractLimit {
        private final List<Long> rtts = new ArrayList<>();
        private final List<Integer> inflights = new ArrayList<>();
        private final List<Boolean> drops = new ArrayList<>();

        RecordingLimit(int initialLimit) {
            super(initialLimit);
        }

        @Override
        protected int _update(long startTime, long rtt, int inflight, boolean didDrop) {
            rtts.add(rtt);
            inflights.add(inflight);
            drops.add(didDrop);
            return getLimit();
        }
    }
}
