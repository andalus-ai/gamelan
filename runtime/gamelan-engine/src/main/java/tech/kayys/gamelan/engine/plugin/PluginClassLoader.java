package tech.kayys.gamelan.engine.plugin;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Custom classloader for plugin isolation.
 *
 * <p>Plugin implementation dependencies use parent-last delegation, while
 * Gamelan plugin API types are always resolved by the host classloader. This
 * prevents a plugin JAR that accidentally bundles API classes from creating
 * incompatible duplicate types.</p>
 */
public class PluginClassLoader extends URLClassLoader {

    private final CopyOnWriteArrayList<String> sharedPackages;

    public PluginClassLoader(Path pluginJar, ClassLoader parent) {
        super(new URL[] { toURL(pluginJar) }, parent);
        this.sharedPackages = new CopyOnWriteArrayList<>();
        // Keep both current and legacy plugin API namespaces host-loaded.
        this.sharedPackages.add("tech.kayys.gamelan.engine.plugin");
        this.sharedPackages.add("tech.kayys.gamelan.plugin");
    }

    /**
     * Add a package to be shared with the parent classloader.
     *
     * <p>The package name is matched on package boundaries, not as an
     * arbitrary string prefix.</p>
     */
    public void addSharedPackage(String packageName) {
        String normalized = Objects.requireNonNull(packageName, "packageName").trim();
        if (normalized.isEmpty() || normalized.endsWith(".")) {
            throw new IllegalArgumentException("packageName must be a fully qualified package name");
        }
        sharedPackages.addIfAbsent(normalized);
    }

    @Override
    protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        synchronized (getClassLoadingLock(name)) {
            Class<?> c = findLoadedClass(name);
            if (c != null) {
                return c;
            }

            if (isSharedPackage(name) || name.startsWith("java.")) {
                return super.loadClass(name, resolve);
            }

            try {
                c = findClass(name);
                if (resolve) {
                    resolveClass(c);
                }
                return c;
            } catch (ClassNotFoundException e) {
                return super.loadClass(name, resolve);
            }
        }
    }

    boolean isSharedPackage(String className) {
        for (String pkg : sharedPackages) {
            if (className.equals(pkg) || className.startsWith(pkg + ".")) {
                return true;
            }
        }
        return false;
    }

    private static URL toURL(Path path) {
        try {
            return path.toUri().toURL();
        } catch (IOException e) {
            throw new RuntimeException("Failed to convert path to URL: " + path, e);
        }
    }
}
