/**
 * The TradersPost API client. Only the packages below are the SDK's API; {@code io.traderspost.internal} and
 * {@code io.traderspost.internal.*} are the generated plumbing (the generated API classes, and the answers the client unwraps: the
 * 150 {@code *Written}, {@code *Previewed} and {@code *Outcome} types) and are neither exported nor documented. On the class path Java
 * cannot hide a public class: there the package name is the whole boundary, and nothing in it is supported.
 */
module io.traderspost {
    requires transitive com.fasterxml.jackson.databind;
    requires com.fasterxml.jackson.annotation;
    requires com.fasterxml.jackson.datatype.jsr310;
    requires transitive org.openapitools.jackson.nullable;
    requires java.net.http;
    requires java.logging;
    requires static jsr305;

    exports io.traderspost;
    exports io.traderspost.model;
    exports io.traderspost.stream;

    // Jackson reads and writes the models and the generated answers by reflection.
    opens io.traderspost to com.fasterxml.jackson.databind;
    opens io.traderspost.model to com.fasterxml.jackson.databind;
    opens io.traderspost.internal.model to com.fasterxml.jackson.databind;
    opens io.traderspost.internal to com.fasterxml.jackson.databind;
}
