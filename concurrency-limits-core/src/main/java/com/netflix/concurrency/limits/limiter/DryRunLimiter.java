/**
 * Copyright 2018 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.concurrency.limits.limiter;

import com.netflix.concurrency.limits.MetricIds;
import com.netflix.concurrency.limits.MetricRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

/**
 * Opt-in, unpartitioned observation-only concurrency limiter.
 *
 * <p>All non-bypassed requests receive a completion listener, including those
 * above the current limit. Samples reflect actual traffic and outcomes, not
 * an enforced workload. This limiter provides no overload protection.</p>
 */
public final class DryRunLimiter<ContextT> extends AbstractLimiter<ContextT> {
    private static final Logger LOG = LoggerFactory.getLogger(DryRunLimiter.class);

    public static class Builder<ContextT> extends AbstractLimiter.Builder<Builder<ContextT>> {
        public Builder<ContextT> bypassLimitResolver(Predicate<ContextT> shouldBypass) {
            return bypassLimitResolverInternal(shouldBypass);
        }

        public DryRunLimiter<ContextT> build() {
            return new DryRunLimiter<>(this);
        }

        @Override
        protected Builder<ContextT> self() {
            return this;
        }
    }

    public static <ContextT> Builder<ContextT> newBuilder() {
        return new Builder<>();
    }

    private final MetricRegistry.Counter wouldRejectCounter;
    private final MetricRegistry.SampleListener inflightDistribution;

    private DryRunLimiter(Builder<ContextT> builder) {
        super(builder);
        this.wouldRejectCounter = builder.registry.counter(MetricIds.WOULD_REJECT_NAME, ID_TAG, builder.name);
        this.inflightDistribution = builder.registry.distribution(MetricIds.INFLIGHT_NAME);
    }

    @Override
    public Optional<Listener> acquire(ContextT context) {
        if (shouldBypass(context)) {
            return createBypassListener();
        }

        // Use the inflight value from the atomic increment rather than a
        // separate check followed by an increment, which races with other calls.
        Listener delegate = createListener(currentInflight -> {
            int limit = getLimit();
            if (currentInflight > limit) {
                wouldRejectCounter.increment();
                LOG.debug("Dry-run limit exceeded: inflight={}, limit={}", currentInflight, limit);
            }
            inflightDistribution.addLongSample(currentInflight);
        });

        // No semaphore or partition permit was acquired. Only finish observation.
        // Protect accounting even if completion and cancellation race.
        return Optional.of(new Listener() {
            private final AtomicBoolean done = new AtomicBoolean(false);

            @Override
            public void onSuccess() {
                if (done.compareAndSet(false, true)) {
                    delegate.onSuccess();
                }
            }

            @Override
            public void onIgnore() {
                if (done.compareAndSet(false, true)) {
                    delegate.onIgnore();
                }
            }

            @Override
            public void onDropped() {
                if (done.compareAndSet(false, true)) {
                    delegate.onDropped();
                }
            }
        });
    }
}
