package shipping;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Exports the declarations. A build runs this where there is no carrier and no database.
 *
 * <p>Without arguments it prints them as JSON. With {@code --artifact <path>} it writes the artifact to
 * install and prints its fingerprint, which needs the native core.
 */
public final class ExportDeclarations {
    private ExportDeclarations() {}

    public static void main(String[] args) throws IOException {
        if (args.length == 0) {
            System.out.println(Shipping.DEFINITION.toJson());
        } else if (args.length == 2 && args[0].equals("--artifact")) {
            Files.write(Path.of(args[1]), Shipping.DEFINITION.buildArtifact());
            System.out.println(Shipping.DEFINITION.fingerprint());
        } else {
            System.err.println("usage: ExportDeclarations [--artifact <path>]");
            System.exit(2);
        }
    }
}
