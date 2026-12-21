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
        }
    }
}
