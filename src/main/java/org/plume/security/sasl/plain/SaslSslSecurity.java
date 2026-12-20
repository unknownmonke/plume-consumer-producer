package org.plume.security.sasl.plain;

import static org.apache.kafka.common.security.auth.SecurityProtocol.SASL_SSL;

/**
 * Holder class for {@code SASL_SSL} authentication protocol.
 *
 * <li> {@code SASL_SSL} - SASL authenticated, TLS-encrypted channel.
 */
public class SaslSslSecurity extends AbstractPlainSaslSecurity {

    public SaslSslSecurity(String username, String password) {
        super(SASL_SSL, username, password);
    }

    public SaslSslSecurity(String jaasConfig) {
        super(SASL_SSL, jaasConfig);
    }
}
