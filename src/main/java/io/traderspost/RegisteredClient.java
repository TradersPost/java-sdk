package io.traderspost;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

/** The app the server made when it was registered with {@link OAuth#register}. The secret is in the answer once: store it. */
public final class RegisteredClient {
    private final String clientId;
    private final String clientSecret;
    private final long clientIdIssuedAt;
    private final long clientSecretExpiresAt;
    private final String clientName;
    private final List<String> redirectUris;
    private final List<String> grantTypes;
    private final List<String> responseTypes;
    private final String tokenEndpointAuthMethod;

    RegisteredClient(JsonNode json) {
        this.clientId = OAuthMetadata.text(json, "client_id");
        this.clientSecret = OAuthMetadata.text(json, "client_secret");
        this.clientIdIssuedAt = number(json, "client_id_issued_at");
        this.clientSecretExpiresAt = number(json, "client_secret_expires_at");
        this.clientName = OAuthMetadata.text(json, "client_name");
        this.redirectUris = OAuthMetadata.strings(json, "redirect_uris");
        this.grantTypes = OAuthMetadata.strings(json, "grant_types");
        this.responseTypes = OAuthMetadata.strings(json, "response_types");
        this.tokenEndpointAuthMethod = OAuthMetadata.text(json, "token_endpoint_auth_method");
    }

    /** A whole or fractional number, as seconds; any other type is the same as absent (0), so a wrong secondary field never loses the secret. */
    private static long number(JsonNode json, String field) {
        JsonNode node = json.get(field);
        return node != null && node.isNumber() ? (long) node.doubleValue() : 0;
    }

    /** @return the client id of the app */
    public String getClientId() {
        return clientId;
    }

    /** @return the secret of a confidential app; null for a public one. Keep it out of source control. */
    @JsonIgnore
    public String getClientSecret() {
        return clientSecret;
    }

    /** @return when the id was issued, in seconds since the epoch (0 when not said) */
    public long getClientIdIssuedAt() {
        return clientIdIssuedAt;
    }

    /** @return when the secret expires, in seconds since the epoch; 0 when it never does */
    public long getClientSecretExpiresAt() {
        return clientSecretExpiresAt;
    }

    /** @return the name shown on the approval screen */
    public String getClientName() {
        return clientName;
    }

    /** @return the redirect URIs the app registered */
    public List<String> getRedirectUris() {
        return redirectUris;
    }

    /** @return the grant types of the app */
    public List<String> getGrantTypes() {
        return grantTypes;
    }

    /** @return the response types of the app */
    public List<String> getResponseTypes() {
        return responseTypes;
    }

    /** @return how the app proves itself at the token endpoint, as the server writes it */
    public String getTokenEndpointAuthMethod() {
        return tokenEndpointAuthMethod;
    }

    /** Hides the secret. */
    @Override
    public String toString() {
        return "RegisteredClient{clientId=" + clientId + ", clientName=" + clientName + "}";
    }
}
