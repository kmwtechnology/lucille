package com.kmwllc.lucille.all;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.kmwllc.lucille.core.ComponentRegistry;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.Stage;
import io.github.classgraph.ClassGraph;
import io.github.classgraph.ClassInfo;
import io.github.classgraph.ClassInfoList;
import io.github.classgraph.ScanResult;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.Test;

/**
 * Checks that every Stage and Connector in lucille-core and the plugins is registered with
 * {@code @AutoService(Stage.class)} or {@code @AutoService(Connector.class)}, so that a config can name it by its simple
 * class name, and that no two of them share a simple name. lucille-all has every module on its classpath, so this
 * covers all of them.
 */
public class ComponentRegistrationTest {

  @Test
  public void testEveryStageIsRegistered() throws Exception {
    checkRegistered(Stage.class);
  }

  @Test
  public void testEveryConnectorIsRegistered() throws Exception {
    checkRegistered(Connector.class);
  }

  private static void checkRegistered(Class<?> baseType) throws Exception {
    Set<String> concrete = findConcreteClasses(baseType);
    assertFalse("No " + baseType.getSimpleName() + " classes found on the classpath", concrete.isEmpty());

    Set<String> unregistered = new TreeSet<>(concrete);
    unregistered.removeAll(ComponentRegistry.getRegisteredClassNames(baseType));
    assertTrue("These " + baseType.getSimpleName() + " classes are missing @AutoService(" + baseType.getSimpleName()
        + ".class), so they can't be named by their simple class name: " + unregistered, unregistered.isEmpty());

    Map<String, List<String>> bySimpleName = new HashMap<>();
    for (String className : concrete) {
      bySimpleName.computeIfAbsent(className.substring(className.lastIndexOf('.') + 1), k -> new ArrayList<>())
          .add(className);
    }
    for (Map.Entry<String, List<String>> entry : bySimpleName.entrySet()) {
      assertEquals("Two " + baseType.getSimpleName() + " classes share a simple name: " + entry.getValue(),
          1, entry.getValue().size());
      assertEquals(entry.getValue().get(0), ComponentRegistry.resolve(entry.getKey(), baseType).getName());
    }
  }

  // Returns the public, concrete subclasses or implementations of the given type in Lucille's packages, leaving out
  // classes compiled from this module's own tests.
  private static Set<String> findConcreteClasses(Class<?> baseType) {
    Set<String> names = new TreeSet<>();
    try (ScanResult scan = new ClassGraph().enableClassInfo().acceptPackages("com.kmwllc.lucille").scan()) {
      ClassInfoList classes = baseType.isInterface()
          ? scan.getClassesImplementing(baseType.getName())
          : scan.getSubclasses(baseType.getName());
      for (ClassInfo info : classes) {
        if (info.isAbstract() || info.isInterface() || !info.isPublic()
            || info.getClasspathElementFile().getPath().contains("test-classes")) {
          continue;
        }
        names.add(info.getName());
      }
    }
    return names;
  }
}
