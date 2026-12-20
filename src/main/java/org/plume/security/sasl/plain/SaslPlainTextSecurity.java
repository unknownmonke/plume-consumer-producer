package org.plume.security.sasl.plain;

import static org.apache.kafka.common.security.auth.SecurityProtocol.SASL_PLAINTEXT;

/**
 * Holder class for {@code SASL_PLAINTEXT} authentication protocol.
 *
 * <li> {@code SASL_PLAINTEXT} - SASL authenticated, non-encrypted channel.
 */
public class SaslPlainTextSecurity extends AbstractPlainSaslSecurity {

    public SaslPlainTextSecurity(String username, String password) {
        super(SASL_PLAINTEXT, username, password);
    }

    public SaslPlainTextSecurity(String jaasConfig) {
        super(SASL_PLAINTEXT, jaasConfig);
    }
}
