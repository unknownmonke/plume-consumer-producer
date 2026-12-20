package org.plume.security.sasl.plain;

import lombok.ToString;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.plume.security.AbstractSecurity;

import java.util.Properties;

import static org.apache.kafka.common.config.SaslConfigs.SASL_JAAS_CONFIG;
import static org.apache.kafka.common.config.SaslConfigs.SASL_MECHANISM;

/**
 * Abstract holder for {@code SASL_PLAINTEXT} and {@code SASL_SSL} authentication protocols with {@code PLAIN} mechanism,
 * and their common JAAS config.
 *
 * <li> {@code PLAIN} - SASL authentication mechanism through HTTP Basic auth (username, password in request headers).
 */
@ToString(callSuper = true)
public class AbstractPlainSaslSecurity extends AbstractSecurity {

    private static final String JAAS_TEMPLATE =
        "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"%s\" password=\"%s\";";

    private final String jaasConfig;


    protected AbstractPlainSaslSecurity(SecurityProtocol protocol, String username, String password) {
        super(protocol);
        this.jaasConfig = String.format(JAAS_TEMPLATE, username, password);
    }

    protected AbstractPlainSaslSecurity(SecurityProtocol protocol, String jaasConfig) {
        super(protocol);
        this.jaasConfig = jaasConfig;
    }


    @Override
    public Properties securityConfig() {
        Properties config = super.securityConfig();
        config.put(SASL_MECHANISM, "PLAIN");
        config.put(SASL_JAAS_CONFIG, jaasConfig);
        return config;
    }
}
