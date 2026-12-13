package org.plume.event;

/**
 * Qualifies the type of event :
 *
 * <ul>
 *     <li> {@code INITIAL}: Initial functional event. Default.
 *     <li> {@code IGNORED}: Notifies a previous event has no utility and should be ignored to a DLQ.
 *     <li> {@code DUPLICATE}: Notifies a previous event is a duplicate and should be ignored to a DLQ.
 *     <li> {@code ERROR}: Notifies an error following consumption of a previous event.
 *     <li> {@code ABORT}: Notifies that a previous event has been aborted.
 *     <li> {@code REPLAY}: Notifies that a previous event should be replayed.
 * </ul>
 *
 * <p> <b>Important note</b> : This differs from {@link org.plume.consumer.faulty.FaultyKey.Status FaultyKey.Status}
 * as it represents an event received from outside, while faulty key status represents a status within the topic replay loop.
 */
public enum Type {
    INITIAL,
    IGNORED,
    DUPLICATE,
    ERROR,
    ABORT,
    REPLAY
}