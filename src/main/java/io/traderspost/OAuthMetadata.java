package io.traderspost;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** What the authorization server says about itself (RFC 8414); read it with {@link OAuth#discover()}. A field the server did not send is null, or an empty list. */
public final class OAuthMetadata {
    private final String issuer;
    private final String authorizationEndpoint;
    private final String tokenEndpoint;
    private final String registrationEndpoint;
    private final List<String> scopesSupported;
    private final List<String> responseTypesSupported;
    private final List<String> grantTypesSupported;
    private final List<String> codeChallengeMethodsSupported;
    private final List<String> tokenEndpointAuthMethodsSupported;
    private final boolean authorizationResponseIssParameterSupported;
    private final boolean clientIdMetadataDocumentSupported;

    OAuthMetadata(JsonNode json) {
        this.issuer = text(json, "issuer");
        this.authorizationEndpoint = text(json, "authorization_endpoint");
        this.tokenEndpoint = text(json, "token_endpoint");
        this.registrationEndpoint = text(json, "registration_endpoint");
        this.scopesSupported = strings(json, "scopes_supported");
        this.responseTypesSupported = strings(json, "response_types_supported");
        this.grantTypesSupported = strings(json, "grant_types_supported");
        this.codeChallengeMethodsSupported = strings(json, "code_challenge_methods_supported");
        this.tokenEndpointAuthMethodsSupported = strings(json, "token_endpoint_auth_methods_supported");
        this.authorizationResponseIssParameterSupported = json.path("authorization_response_iss_parameter_supported").asBoolean(false);
        this.clientIdMetadataDocumentSupported = json.path("client_id_metadata_document_supported").asBoolean(false);
    }

    static String text(JsonNode json, String field) {
        JsonNode node = json.get(field);
        return node != null && node.isTextual() ? node.asText() : null;
    }

    static List<String> strings(JsonNode json, String field) {
        List<String> values = new ArrayList<>();
        JsonNode node = json.get(field);
        if (node != null && node.isArray()) {
            for (JsonNode entry : node) {
                if (entry.isTextual()) {
                    values.add(entry.asText());
                }
            }
        }
        return Collections.unmodifiableList(values);
    }

    /** @return the issuer: what the {@code iss} of a redirect must be (see {@link OAuth#parseCallback}) */
    public String getIssuer() {
        return issuer;
    }

    /** @return the sign-in page to send the person to */
    public String getAuthorizationEndpoint() {
        return authorizationEndpoint;
    }

    /** @return where codes and refresh tokens are traded for tokens */
    public String getTokenEndpoint() {
        return tokenEndpoint;
    }

    /** @return where an app registers, or null */
    public String getRegistrationEndpoint() {
        return registrationEndpoint;
    }

    /** @return the scopes the server knows, as it writes them */
    public List<String> getScopesSupported() {
        return scopesSupported;
    }

    /** @return the response types the server supports */
    public List<String> getResponseTypesSupported() {
        return responseTypesSupported;
    }

    /** @return the grant types the server supports */
    public List<String> getGrantTypesSupported() {
        return grantTypesSupported;
    }

    /** @return the PKCE methods the server supports ({@code S256}) */
    public List<String> getCodeChallengeMethodsSupported() {
        return codeChallengeMethodsSupported;
    }

    /** @return the ways an app may prove itself at the token endpoint */
    public List<String> getTokenEndpointAuthMethodsSupported() {
        return tokenEndpointAuthMethodsSupported;
    }

    /** @return whether a redirect carries the {@code iss} of the server (RFC 9207) */
    public boolean isAuthorizationResponseIssParameterSupported() {
        return authorizationResponseIssParameterSupported;
    }

    /** @return whether an https address may be the client id of an app that registered nowhere (a {@link ClientMetadataDocument}) */
    public boolean isClientIdMetadataDocumentSupported() {
        return clientIdMetadataDocumentSupported;
    }
}
