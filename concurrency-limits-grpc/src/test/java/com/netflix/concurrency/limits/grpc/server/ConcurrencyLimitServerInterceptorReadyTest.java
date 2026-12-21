package com.netflix.concurrency.limits.grpc.server;

import com.netflix.concurrency.limits.Limiter;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import org.junit.Test;

import java.util.Optional;

import static com.netflix.concurrency.limits.grpc.util.InterceptorTestUtil.METHOD_DESCRIPTOR;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.*;

public class ConcurrencyLimitServerInterceptorReadyTest {
    private final Limiter.Listener permit = mock(Limiter.Listener.class);
    private final ConcurrencyLimitServerInterceptor interceptor =
            ConcurrencyLimitServerInterceptor.newBuilder(context -> Optional.of(permit)).build();

    @SuppressWarnings("unchecked")
    private ServerCall.Listener<String> intercept(ServerCall.Listener<String> delegate) {
        ServerCall<String, String> call = mock(ServerCall.class);
        when(call.getMethodDescriptor()).thenReturn(METHOD_DESCRIPTOR);
        return interceptor.interceptCall(call, new Metadata(), (wrapped, headers) -> delegate);
    }

    @Test
    public void readinessFailureReleasesOnceEvenIfCancelledLater() {
        RuntimeException failure = new IllegalStateException("not ready");
        ServerCall.Listener<String> listener = intercept(new ServerCall.Listener<String>() {
            @Override
            public void onReady() {
                throw failure;
            }
        });
        try {
            listener.onReady();
            fail("expected the downstream failure");
        } catch (RuntimeException e) {
            assertSame(failure, e);
        }
        verify(permit).onIgnore();
        listener.onCancel();
        verifyNoMoreInteractions(permit);
    }

    @Test
    public void ordinaryReadinessDoesNotReleaseThePermit() {
        ServerCall.Listener<String> listener = intercept(new ServerCall.Listener<String>() {});
        listener.onReady();
        listener.onReady();
        verifyNoInteractions(permit);
        listener.onCancel();
        verify(permit).onDropped();
    }
}
