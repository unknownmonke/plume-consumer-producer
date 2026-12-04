package org.plume.event;

import lombok.NonNull;

import java.io.Serializable;

/**
 * Identity of the entity triggering the event within the producing service.
 *
 * <p> Can be :
 *
 * <li> ID of end user triggering the event.
 * <li> Technical user account.
 * <li> Other.
 *
 * <p> Kept as separate class to allow for extension.
 */
public record Identity(@NonNull String identifier) implements Serializable {}
