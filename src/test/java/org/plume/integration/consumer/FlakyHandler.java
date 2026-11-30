package org.plume.integration.consumer;

import org.apache.kafka.common.header.Headers;
import org.plume.consumer.retry.RetriableException;
import org.plume.event.Event;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

/**
 * Unreliable handler that retries a number of times and counts its invocations (number of retries) and successes.
 *
 * <p> Invocations and successes together prove that a retry happened.
 * A success that follows N failed calls cannot occur without re-invoking the handler.
 */
public class FlakyHandler implements BiConsumer<Headers, Event> {

    private final AtomicInteger invocations = new AtomicInteger();
    private final AtomicInteger successes = new AtomicInteger();
    private volatile int failuresBeforeSuccess;

    // Resets.
    public void failTimes(int n) {
        failuresBeforeSuccess = n;
        invocations.set(0);
        successes.set(0);
    }

    public int getInvocations() {
        return invocations.get();
    }

    public int getSuccesses() {
        return successes.get();
    }

    @Override
    public void accept(Headers headers, Event event) {
        if (invocations.incrementAndGet() <= failuresBeforeSuccess) {
            throw new RetriableException("Simulated retry #" + invocations.get());
        }
        successes.incrementAndGet();
    }
}
