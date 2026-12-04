package org.plume.event;

/**
 * Qualifies the type of event :
 *
 * <li> {@code INITIAL} : Initial functional event. Default.
 * <li> {@code IGNORED} : Notifies a previous event should be ignored to a DLQ (duplicate, not needed by consumer).
 * <li> {@code ERROR} : Notifies an error following consumption of a previous event.
 * <li> {@code ABORT} : Notifies that a previous event has been aborted.
 * <li> {@code REPLAY} : Notifies that a previous event should be replayed.
 */
public enum Type {
    INITIAL,
    IGNORED,
    ERROR,
    ABORT,
    REPLAY
}