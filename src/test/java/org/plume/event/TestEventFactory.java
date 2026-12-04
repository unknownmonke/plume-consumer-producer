package org.plume.event;

import java.time.Instant;

public class TestEventFactory {

    public static Event buildTestEvent() {
        return EventFactory.buildInitial(
            "payload",
            new Source("plume-test", "plume"),
            new Identity("test"),
            Instant.now(),
            "test-event",
            null);
    }
}
