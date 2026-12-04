package org.plume.event;

import lombok.NonNull;

import java.io.Serializable;

/**
 * Holds information about organization service and component producing the event.
 *
 * <p> Each event must have a source.
 *
 * @param app Identifier of the producing service.
 * @param domain Functional domain of the producing service.
 * @param component Identifier of the producing component within the service (optional).
 */
public record Source(
    @NonNull String app,
    @NonNull String domain,
    String component
) implements Serializable {

    public Source(String app, String domain) {
        this(app, domain, null);
    }
}
