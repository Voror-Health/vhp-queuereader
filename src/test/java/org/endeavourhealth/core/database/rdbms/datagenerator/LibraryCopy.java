package org.endeavourhealth.core.database.rdbms.datagenerator;

import org.endeavourhealth.core.database.rdbms.ConnectionManager;

import java.io.InputStream;
import java.util.jar.JarFile;

/** Loads the library's own copy of the class this app overrides, to compare the two. Everything it uses is shared. */
final class LibraryCopy {

    private LibraryCopy() {
    }

    static Class<?> load() throws Exception {
        String name = RdbmsSubscriberZipFileUUIDsDal.class.getName();
        String jar = java.nio.file.Path.of(ConnectionManager.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
        byte[] bytes;
        try (JarFile file = new JarFile(jar); InputStream in = file.getInputStream(file.getEntry(name.replace('.', '/') + ".class"))) {
            bytes = in.readAllBytes();
        }
        return new ClassLoader(LibraryCopy.class.getClassLoader()) {
            Class<?> define() {
                return defineClass(name, bytes, 0, bytes.length);
            }
        }.define();
    }
}
