package org.plume.security;

import java.util.Properties;

/**
 * Holds client-related configuration about security (authentication) for either cluster or schema registry.
 */
@FunctionalInterface
public interface Security {

    Properties securityConfig();
}
