package shipping;

/** Prints the declarations. A build runs this where there is no carrier and no database. */
public final class ExportDeclarations {
    private ExportDeclarations() {}

    public static void main(String[] args) {
        System.out.println(Shipping.DEFINITION.toJson());
    }
}
