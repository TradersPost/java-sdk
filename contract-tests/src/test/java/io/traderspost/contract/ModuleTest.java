package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostClient;
import java.io.InputStream;
import java.lang.module.ModuleDescriptor;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The generated plumbing (the 150 Written, Previewed and Outcome types, the generated API classes) is not exported by the module. */
class ModuleTest {
    // An application that also has javax.annotation-api on its module path does not compile when jsr305 comes with the SDK.
    @Test
    void theNullnessAnnotationsDoNotComeWithTheSdk() throws Exception {
        java.nio.file.Path where = java.nio.file.Paths.get(TradersPostClient.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        String pom;
        if (java.nio.file.Files.isDirectory(where)) {
            pom = java.nio.file.Files.readString(where.getParent().getParent().resolve("pom.xml"));
        } else {
            try (java.util.jar.JarFile jar = new java.util.jar.JarFile(where.toFile())) {
                pom = new String(jar.getInputStream(jar.getEntry("META-INF/maven/io.traderspost/traderspost-sdk/pom.xml")).readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            }
        }
        java.util.regex.Matcher dependency = java.util.regex.Pattern.compile("<artifactId>jsr305</artifactId>(.*?)</dependency>", java.util.regex.Pattern.DOTALL).matcher(pom);
        assertTrue(dependency.find());
        assertTrue(dependency.group(1).contains("<scope>provided</scope>"), dependency.group(1));
    }

    @Test
    void onlyTheThreePublicPackagesAreExported() throws Exception {
        java.nio.file.Path where = java.nio.file.Paths.get(TradersPostClient.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (java.util.jar.JarFile jar = java.nio.file.Files.isDirectory(where) ? null : new java.util.jar.JarFile(where.toFile());
             InputStream stream = jar == null ? java.nio.file.Files.newInputStream(where.resolve("module-info.class")) : jar.getInputStream(jar.getEntry("module-info.class"))) {
            assertNotNull(stream, "the jar has a module descriptor");
            ModuleDescriptor module = ModuleDescriptor.read(stream);

            assertEquals("io.traderspost", module.name());
            Set<String> exported = module.exports().stream().map(ModuleDescriptor.Exports::source).collect(Collectors.toSet());
            assertEquals(Set.of("io.traderspost", "io.traderspost.model", "io.traderspost.stream"), exported);
            assertTrue(module.packages().contains("io.traderspost.internal.model"), "the plumbing is in the module, unexported");
            // TokenSet writes its expiry through a private member, which Jackson reaches only in an opened package.
            assertTrue(module.opens().stream().anyMatch(opened -> opened.source().equals("io.traderspost") && opened.targets().contains("com.fasterxml.jackson.databind")));
        }
    }
}
