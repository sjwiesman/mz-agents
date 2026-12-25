import java.lang.module.ModuleDescriptor.Exports;
import java.lang.module.ModuleFinder;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Executable;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Checks that the SDK exports one package, whose signatures have only its own types and those of the JDK
 * outside java.lang.foreign. The argument is the SDK as a jar or directory, which is also on the class path.
 */
final class CheckApi {
    private static final String API = "com.materialize.workflows";
    private static final Pattern QUALIFIED = Pattern.compile("(?<![\\w$.])((?:[a-z_]\\w*\\.)+)[A-Z]\\w*");

    public static void main(String[] args) throws Exception {
        var module = ModuleFinder.of(Path.of(args[0])).find(API).orElseThrow();
        Set<String> exported = module.descriptor().exports().stream()
                .filter(export -> !export.isQualified())
                .map(Exports::source)
                .collect(Collectors.toSet());
        var problems = new TreeSet<String>();
        if (!exported.equals(Set.of(API))) {
            problems.add("exported packages: " + exported);
        }

        List<String> names;
        try (var reader = module.open(); var files = reader.list()) {
            names = files.filter(file -> file.matches("com/materialize/workflows/[^/]+\\.class"))
                    .map(file -> file.substring(0, file.length() - ".class".length()).replace('/', '.'))
                    .toList();
        }
        int checked = 0;
        for (String name : names) {
            // Initializing a class could load the native core.
            Class<?> type = Class.forName(name, false, CheckApi.class.getClassLoader());
            if (!visible(type)) {
                continue;
            }
            checked++;
            for (String signature : signatures(type)) {
                var types = QUALIFIED.matcher(signature);
                while (types.find()) {
                    String used = types.group(1);
                    boolean allowed = used.equals(API + ".")
                            || used.startsWith("java.") && !used.startsWith("java.lang.foreign.");
                    if (!allowed) {
                        problems.add(name + ": " + signature);
                    }
                }
            }
        }
        if (checked == 0) {
            problems.add("no public types in " + args[0]);
        }
        if (!problems.isEmpty()) {
            problems.forEach(System.err::println);
            System.exit(1);
        }
        System.out.println("checked the signatures of " + checked + " public types");
    }

    /** Whether an application can name the type, which includes everything that encloses it. */
    private static boolean visible(Class<?> type) {
        if (type.isAnonymousClass() || type.isLocalClass()) {
            return false;
        }
        for (Class<?> at = type; at != null; at = at.getEnclosingClass()) {
            if (!exposed(at.getModifiers())) {
                return false;
            }
        }
        return true;
    }

    private static boolean exposed(int modifiers) {
        return Modifier.isPublic(modifiers) || Modifier.isProtected(modifiers);
    }

    private static List<String> signatures(Class<?> type) {
        var found = new ArrayList<String>();
        found.add(type.toGenericString());
        if (type.getGenericSuperclass() != null) {
            found.add(type.getGenericSuperclass().getTypeName());
        }
        Stream.of(type.getGenericInterfaces()).map(Type::getTypeName).forEach(found::add);
        annotations(type, found);
        for (Field field : type.getDeclaredFields()) {
            if (exposed(field.getModifiers())) {
                found.add(field.toGenericString());
                annotations(field, found);
            }
        }
        Stream<Executable> members = Stream.concat(
                Stream.of(type.getDeclaredConstructors()), Stream.of(type.getDeclaredMethods()));
        members.filter(member -> exposed(member.getModifiers()) && !member.isSynthetic()).forEach(member -> {
            found.add(member.toGenericString());
            annotations(member, found);
        });
        return found;
    }

    private static void annotations(AnnotatedElement element, List<String> found) {
        for (var annotation : element.getDeclaredAnnotations()) {
            found.add("@" + annotation.annotationType().getName());
        }
    }
}
