package io.traderspost;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/** What the API says about itself as a resource (RFC 9728): which authorization servers issue its tokens. Read it with {@link OAuth#protectedResource()}. */
public final class ProtectedResourceMetadata {
    private final String resource;
    private final List<String> authorizationServers;
    private final List<String> scopesSupported;
    private final List<String> bearerMethodsSupported;

    ProtectedResourceMetadata(JsonNode json) {
        this.resource = OAuthMetadata.text(json, "resource");
        this.authorizationServers = OAuthMetadata.strings(json, "authorization_servers");
        this.scopesSupported = OAuthMetadata.strings(json, "scopes_supported");
        this.bearerMethodsSupported = OAuthMetadata.strings(json, "bearer_methods_supported");
    }

    /** @return the address of the API */
    public String getResource() {
        return resource;
    }

    /** @return the issuers of the authorization servers whose tokens the API accepts */
    public List<String> getAuthorizationServers() {
        return authorizationServers;
    }

    /** @return the scopes the API knows, as it writes them */
    public List<String> getScopesSupported() {
        return scopesSupported;
    }

    /** @return how a token may be sent ({@code header}) */
    public List<String> getBearerMethodsSupported() {
        return bearerMethodsSupported;
    }
}
