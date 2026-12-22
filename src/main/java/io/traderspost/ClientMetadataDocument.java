package io.traderspost;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * The JSON an app hosts at its own https address to use that address as its client id, with no registration
 * ({@link OAuthMetadata#isClientIdMetadataDocumentSupported()}). The server fetches it when someone first approves the app. It is
 * always a public app: {@link #toJson()} writes the fixed fields of one.
 */
public final class ClientMetadataDocument {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_CLIENT_ID_LENGTH = 100;
    private static final int MAX_CLIENT_NAME_LENGTH = 100;
    private static final int MAX_REDIRECT_URI_LENGTH = 2048;
    private static final List<String> BROWSER_SCHEMES = Arrays.asList("javascript", "vbscript", "data", "blob", "file", "filesystem", "about", "ftp", "ws", "wss");

    private final String clientId;
    private final String clientName;
    private final List<String> redirectUris;
    private final String clientUri;
    private final String logoUri;

    /**
     * A document.
     *
     * @param clientId the address the document is served from: https, with a path and no fragment
     * @param clientName shown on the approval screen
     * @param redirectUris 1 to 20 addresses
     * @param clientUri the home page of the app, or null
     * @param logoUri the logo of the app, or null
     */
    public ClientMetadataDocument(String clientId, String clientName, List<String> redirectUris, String clientUri, String logoUri) {
        this.clientId = clientId;
        this.clientName = clientName;
        this.redirectUris = Collections.unmodifiableList(new ArrayList<>(redirectUris == null ? Collections.<String>emptyList() : redirectUris));
        this.clientUri = clientUri;
        this.logoUri = logoUri;
    }

    /**
     * A document with no home page and no logo.
     *
     * @param clientId the address the document is served from: https, with a path and no fragment
     * @param clientName shown on the approval screen
     * @param redirectUris 1 to 20 addresses
     */
    public ClientMetadataDocument(String clientId, String clientName, List<String> redirectUris) {
        this(clientId, clientName, redirectUris, null, null);
    }

    /** @return the address the document is served from */
    public String getClientId() {
        return clientId;
    }

    /** @return the name shown on the approval screen */
    public String getClientName() {
        return clientName;
    }

    /** @return the redirect URIs */
    public List<String> getRedirectUris() {
        return redirectUris;
    }

    /**
     * Validates the document and writes it, with the fixed fields a public app has ({@code token_endpoint_auth_method} none, the
     * grant types {@code authorization_code} and {@code refresh_token}, the response type {@code code}).
     *
     * @return the JSON to serve at {@link #getClientId()}
     * @throws TradersPostInvalidArgumentException when the client id is not an https address of at most 100 characters with a path, and no query, user information, fragment or dot segment; the name is empty or longer than 100 characters; there are not 1 to 20 redirect URIs; or a redirect URI is not https, http on a loopback host, or a private-use scheme (the rules of the server)
     */
    public String toJson() {
        assertDocumentUri(clientId);
        if (clientName == null || clientName.trim().isEmpty() || utf8Length(clientName) > MAX_CLIENT_NAME_LENGTH) {
            throw new TradersPostInvalidArgumentException("A client metadata document needs a client_name of 1 to 100 characters.");
        }
        if (redirectUris.isEmpty() || redirectUris.size() > 20) {
            throw new TradersPostInvalidArgumentException("A client metadata document needs 1 to 20 redirect_uris.");
        }
        for (String redirectUri : redirectUris) {
            assertRedirectUri(redirectUri);
        }
        ObjectNode json = MAPPER.createObjectNode();
        json.put("client_id", clientId);
        json.put("client_name", clientName);
        ArrayNode uris = json.putArray("redirect_uris");
        redirectUris.forEach(uris::add);
        if (clientUri != null && !clientUri.isEmpty()) {
            json.put("client_uri", clientUri);
        }
        if (logoUri != null && !logoUri.isEmpty()) {
            json.put("logo_uri", logoUri);
        }
        ArrayNode grants = json.putArray("grant_types");
        grants.add("authorization_code").add("refresh_token");
        json.putArray("response_types").add("code");
        json.put("token_endpoint_auth_method", ClientAuthMethod.NONE.getValue());
        try {
            return MAPPER.writeValueAsString(json);
        } catch (JsonProcessingException unexpected) {
            throw new TradersPostInvalidArgumentException("The client metadata document could not be written.", unexpected);
        }
    }

    private static int utf8Length(String text) {
        return text.getBytes(StandardCharsets.UTF_8).length;
    }

    private static boolean forbiddenCharacter(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c <= 0x20 || c == 0x7f || c == '\\') {
                return true;
            }
        }
        return false;
    }

    /** The rules of the server for the address a document is served from: https, a path, no query, user information, fragment or dot segment, at most 100 characters. */
    private static void assertDocumentUri(String clientId) {
        String problem = "The client id of a client metadata document is the https address it is served from: at most 100 characters, a path, and no query, user information, fragment or dot segment.";
        if (clientId == null || clientId.isEmpty() || utf8Length(clientId) > MAX_CLIENT_ID_LENGTH || forbiddenCharacter(clientId) || clientId.indexOf('#') >= 0 || clientId.indexOf('?') >= 0) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        URI parsed;
        try {
            parsed = new URI(clientId);
        } catch (URISyntaxException notAnAddress) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        String path = parsed.getRawPath();
        if (!"https".equalsIgnoreCase(parsed.getScheme()) || parsed.getHost() == null || parsed.getRawUserInfo() != null
            || path == null || path.isEmpty()) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        for (String segment : path.split("/", -1)) {
            String decoded = percentDecode(segment);
            if (decoded.equals(".") || decoded.equals("..")) {
                throw new TradersPostInvalidArgumentException("The client id of a client metadata document must not have a dot segment (/./ or /../).");
            }
        }
    }

    private static String percentDecode(String segment) {
        try {
            return URI.create("http://x/" + segment).getPath().substring(1);
        } catch (IllegalArgumentException notEscaped) {
            return segment;
        }
    }

    /** The redirect policy of the server: https; http only on a loopback host; a private-use scheme (a reverse domain name, with or without a host); no user information or fragment. */
    private static void assertRedirectUri(String redirectUri) {
        String problem = "A redirect URI of a client metadata document must be https, http on a loopback host (localhost, 127.0.0.1, [::1]) or a private-use scheme such as com.example.app:/oauth2redirect, without user information or a fragment, and at most 2048 characters.";
        if (redirectUri == null || redirectUri.isEmpty() || redirectUri.length() > MAX_REDIRECT_URI_LENGTH || forbiddenCharacter(redirectUri)) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        URI parsed;
        try {
            parsed = new URI(redirectUri);
        } catch (URISyntaxException notAnAddress) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(Locale.ROOT);
        if (scheme.isEmpty() || parsed.getRawUserInfo() != null || parsed.getRawFragment() != null || BROWSER_SCHEMES.contains(scheme)) {
            throw new TradersPostInvalidArgumentException(problem);
        }
        String host = parsed.getHost();
        if (host == null || host.isEmpty()) {
            // RFC 8252 section 7.1: a reverse domain name, with a path and no host.
            String path = parsed.getRawPath();
            if (scheme.equals("http") || scheme.equals("https") || !scheme.contains(".") || parsed.isOpaque() || path == null || path.isEmpty()) {
                throw new TradersPostInvalidArgumentException(problem);
            }
            return;
        }
        String name = host.toLowerCase(Locale.ROOT);
        if (scheme.equals("http") && !(name.equals("localhost") || name.equals("127.0.0.1") || name.equals("[::1]"))) {
            throw new TradersPostInvalidArgumentException(problem);
        }
    }
}
