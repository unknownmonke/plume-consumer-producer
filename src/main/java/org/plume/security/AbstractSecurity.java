package org.plume.security;

import lombok.RequiredArgsConstructor;
import lombok.ToString;
import org.apache.kafka.common.security.auth.SecurityProtocol;

import java.util.Properties;

import static org.apache.kafka.clients.CommonClientConfigs.SECURITY_PROTOCOL_CONFIG;

/**
 * Common holder class for cluster authentication protocol in all implementations.
 */
@ToString
@RequiredArgsConstructor
public abstract class AbstractSecurity implements Security {

    final SecurityProtocol protocol;


    @Override
    public Properties securityConfig() {
        Properties config = new Properties();
        config.put(SECURITY_PROTOCOL_CONFIG, protocol.name());
        return config;
    }
}
