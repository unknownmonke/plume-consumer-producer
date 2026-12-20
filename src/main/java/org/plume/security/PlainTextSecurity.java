package org.plume.security;

import lombok.ToString;

import static org.apache.kafka.common.security.auth.SecurityProtocol.PLAINTEXT;

/**
 * Holder class for {@code PLAINTEXT} authentication protocol.
 *
 * <li> {@code PLAINTEXT} - un-authenticated, non-encrypted channel.
 */
@ToString(callSuper = true)
public class PlainTextSecurity extends AbstractSecurity {

    public PlainTextSecurity() {
        super(PLAINTEXT);
    }
}
