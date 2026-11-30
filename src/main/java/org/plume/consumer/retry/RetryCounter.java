package org.plume.consumer.retry;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.plume.event.Event;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A counter cache that stores retry counter for records, according to configured policy.
 */
@Slf4j
@RequiredArgsConstructor
public class RetryCounter {

    public final Map<ConsumerRecord<String, Event>, Long> retriesStore = new ConcurrentHashMap<>();
    private final Integer maxRetriesPerMessage;


    public void increment(ConsumerRecord<String, Event> consumerRecord) {
        // Puts 1 if absent, sums otherwise, returns result.
        Long retryCount = retriesStore.merge(consumerRecord, 1L, Long::sum);

        log.info("Incremented retry count to {} for key: {}", retryCount, consumerRecord.key());
    }

    public void remove(ConsumerRecord<String, Event> consumerRecord) {
        this.retriesStore.remove(consumerRecord);
    }

    public boolean canRetry(ConsumerRecord<String, Event> consumerRecord) {
        Long retryCount = retriesStore.get(consumerRecord);
        return retryCount != null && retryCount < maxRetriesPerMessage;
    }
}
