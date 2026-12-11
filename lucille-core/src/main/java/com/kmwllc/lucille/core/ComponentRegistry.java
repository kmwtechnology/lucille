package com.kmwllc.lucille.core;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds the component classes registered on the classpath, and resolves the class a config names for a component.
 *
 * <p>A component class is registered by annotating it with {@code @com.google.auto.service.AutoService(Base.class)},
 * where {@code Base} is the component's base type, such as {@link Stage} or {@link Connector}. Google AutoService
 * generates each module's {@code META-INF/services/<base type>} file at compile time, and this class reads those files.
 * It reads them itself rather than through {@link java.util.ServiceLoader}, so components do not need a public no-arg
 * constructor.
 *
 * <p>A class name in a config is resolved by {@link #resolve(String, Class)}:
 * <ul>
 *   <li>A name containing a dot is a fully qualified class name, loaded directly. Any class can be named this way,
 *   registered or not.</li>
 *   <li>A name without a dot is the simple name of a registered class, such as {@code ExtractEntities}, and must match
 *   it exactly, including case. If more than one registered class has that simple name, the name is ambiguous and the
 *   fully qualified name must be used.</li>
 * </ul>
 */
public final class ComponentRegistry {

  private static final Logger log = LoggerFactory.getLogger(ComponentRegistry.class);

  // a simple name this many edits or fewer from a registered one is suggested when it matches nothing
  private static final int MAX_SUGGESTION_DISTANCE = 2;

  private ComponentRegistry() {
  }

  /**
   * Returns the class that the given name refers to, which must be a subtype of the given base type.
   *
   * @param name a fully qualified class name, or the simple name of a class registered for the base type
   * @param baseType the base type the class must extend or implement, such as {@code Stage.class}
   * @throws ClassNotFoundException if no class has the given name. For a simple name, the message suggests registered
   *     names that are close to it.
   * @throws IllegalArgumentException if the name is empty, the class is not a subtype of the base type, or a simple
   *     name matches more than one registered class
   */
  public static <T> Class<? extends T> resolve(String name, Class<T> baseType) throws ClassNotFoundException {
    String kind = baseType.getSimpleName();
    if (name == null || name.isBlank()) {
      throw new IllegalArgumentException("No " + kind + " class specified");
    }

    Class<?> raw = name.contains(".") ? Class.forName(name) : resolveSimpleName(name, baseType);

    if (!baseType.isAssignableFrom(raw)) {
      throw new IllegalArgumentException("Class " + name + " is not a " + kind);
    }
    return raw.asSubclass(baseType);
  }

  /**
   * Returns the fully qualified names of the classes registered for the given base type, read from every
   * {@code META-INF/services/<base type>} file on the classpath. The classes are not loaded. Returns an empty set if
   * there are none or the files can't be read.
   */
  public static Set<String> getRegisteredClassNames(Class<?> baseType) {
    String resource = "META-INF/services/" + baseType.getName();
    Set<String> classNames = new LinkedHashSet<>();
    try {
      Enumeration<URL> resources = classLoader().getResources(resource);
      while (resources.hasMoreElements()) {
        URL url = resources.nextElement();
        try (InputStream in = url.openStream();
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
          String line;
          while ((line = reader.readLine()) != null) {
            // service files may contain comments after a '#'
            int comment = line.indexOf('#');
            if (comment >= 0) {
              line = line.substring(0, comment);
            }
            line = line.trim();
            if (!line.isEmpty()) {
              classNames.add(line);
            }
          }
        }
      }
    } catch (IOException e) {
      log.warn("Could not read the {} resources that register {} classes.", resource, baseType.getSimpleName(), e);
    }
    return classNames;
  }

  /**
   * Returns the simple name of the class with the given fully qualified (binary) name: the part after the last dot,
   * and after the last '$' for a nested class.
   */
  static String simpleName(String className) {
    String name = className.substring(className.lastIndexOf('.') + 1);
    return name.substring(name.lastIndexOf('$') + 1);
  }

  private static Class<?> resolveSimpleName(String name, Class<?> baseType) throws ClassNotFoundException {
    String kind = baseType.getSimpleName();
    Set<String> registered = getRegisteredClassNames(baseType);

    List<String> matches = new ArrayList<>();
    for (String className : registered) {
      if (simpleName(className).equals(name)) {
        matches.add(className);
      }
    }

    if (matches.size() > 1) {
      throw new IllegalArgumentException(kind + " class name " + name + " is ambiguous: it is the simple name of more "
          + "than one registered " + kind + " on the classpath " + matches + ". Use the fully qualified class name instead.");
    }

    if (matches.isEmpty()) {
      List<String> suggestions = suggest(name, registered);
      String message = kind + " class not found: " + name + ". A class name without a package must be the exact simple "
          + "name of a " + kind + " registered on the classpath.";
      if (!suggestions.isEmpty()) {
        message += " Did you mean " + String.join(" or ", suggestions) + "?";
      } else {
        message += " Check that the module providing it is on the classpath, or use the fully qualified class name.";
      }
      throw new ClassNotFoundException(message);
    }

    try {
      return Class.forName(matches.get(0), false, classLoader());
    } catch (ClassNotFoundException | LinkageError e) {
      throw new ClassNotFoundException(kind + " " + matches.get(0) + " is registered on the classpath but could not "
          + "be loaded: " + e, e);
    }
  }

  // Returns the registered simple names within a few edits of the given name, ignoring case, closest first.
  private static List<String> suggest(String name, Set<String> registered) {
    String lowerName = name.toLowerCase(Locale.ROOT);
    List<String> suggestions = new ArrayList<>();
    for (int distance = 0; distance <= MAX_SUGGESTION_DISTANCE && suggestions.isEmpty(); distance++) {
      for (String className : registered) {
        String candidate = simpleName(className);
        if (editDistance(lowerName, candidate.toLowerCase(Locale.ROOT)) == distance && !suggestions.contains(candidate)) {
          suggestions.add(candidate);
        }
      }
    }
    return suggestions;
  }

  // Levenshtein distance between two strings.
  private static int editDistance(String a, String b) {
    int[] previous = new int[b.length() + 1];
    int[] current = new int[b.length() + 1];
    for (int j = 0; j <= b.length(); j++) {
      previous[j] = j;
    }
    for (int i = 1; i <= a.length(); i++) {
      current[0] = i;
      for (int j = 1; j <= b.length(); j++) {
        int substitution = previous[j - 1] + (a.charAt(i - 1) == b.charAt(j - 1) ? 0 : 1);
        current[j] = Math.min(substitution, Math.min(previous[j] + 1, current[j - 1] + 1));
      }
      int[] swap = previous;
      previous = current;
      current = swap;
    }
    return previous[b.length()];
  }

  private static ClassLoader classLoader() {
    ClassLoader loader = Thread.currentThread().getContextClassLoader();
    return loader != null ? loader : ComponentRegistry.class.getClassLoader();
  }
}
