package tech.kayys.gamelan.engine.plugin;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;

class PluginClassLoaderTest {

    @Test
    void sharesPluginApiPackagesOnPackageBoundaries() {
        try (PluginClassLoader classLoader = new PluginClassLoader(
                Path.of("does-not-need-to-exist.jar"), getClass().getClassLoader())) {
            assertTrue(classLoader.isSharedPackage(
                    "tech.kayys.gamelan.engine.plugin.GamelanPlugin"));
            assertTrue(classLoader.isSharedPackage(
                    "tech.kayys.gamelan.plugin.event.GenericPluginEvent"));
            assertFalse(classLoader.isSharedPackage(
                    "tech.kayys.gamelan.engine.pluginfoo.UnrelatedType"));
            assertFalse(classLoader.isSharedPackage(
                    "tech.kayys.gamelan.pluginx.UnrelatedType"));
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void rejectsInvalidSharedPackageNames() throws Exception {
        try (PluginClassLoader classLoader = new PluginClassLoader(
                Path.of("does-not-need-to-exist.jar"), getClass().getClassLoader())) {
            assertThrows(NullPointerException.class, () -> classLoader.addSharedPackage(null));
            assertThrows(IllegalArgumentException.class, () -> classLoader.addSharedPackage(" "));
            assertThrows(IllegalArgumentException.class, () -> classLoader.addSharedPackage("example."));
        }
    }
}
