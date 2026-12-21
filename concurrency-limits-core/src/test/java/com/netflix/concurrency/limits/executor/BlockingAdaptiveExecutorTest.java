package com.netflix.concurrency.limits.executor;

import com.netflix.concurrency.limits.Limiter;
import com.netflix.concurrency.limits.executors.BlockingAdaptiveExecutor;
import org.junit.Test;

import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;

public class BlockingAdaptiveExecutorTest {
    private int ignored;
    private final Limiter.Listener listener = new Limiter.Listener() {
        public void onIgnore() { ignored++; }
        public void onSuccess() { fail("Unexpected success"); }
        public void onDropped() { fail("Unexpected drop"); }
    };

    private Executor limited(Executor delegate) {
        return BlockingAdaptiveExecutor.newBuilder()
                .limiter(context -> Optional.of(listener))
                .executor(delegate)
                .build();
    }

    private void assertPropagated(Runnable action, Error failure) {
        try {
            action.run();
            fail("Expected original failure");
        } catch (Error e) {
            assertSame(failure, e);
        }
        assertEquals(1, ignored);
    }

    @Test
    public void releasesOnDeferredTaskError() {
        AtomicReference<Runnable> queued = new AtomicReference<>();
        Error failure = new AssertionError("task failed");
        limited(queued::set).execute(() -> { throw failure; });
        assertEquals(0, ignored);
        assertPropagated(queued.get(), failure);
    }

    @Test
    public void releasesOnceOnInlineTaskError() {
        Error failure = new AssertionError("task failed");
        assertPropagated(() -> limited(Runnable::run).execute(() -> { throw failure; }), failure);
    }

    @Test
    public void releasesOnSubmissionError() {
        Error failure = new AssertionError("submission failed");
        Executor rejecting = limited(task -> { throw failure; });
        assertPropagated(() -> rejecting.execute(() -> fail("Task ran")), failure);
    }
}
