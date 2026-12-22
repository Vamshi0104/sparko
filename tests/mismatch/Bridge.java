package sparko;

/** Disposable incompatible handshake. This class must never be registered. */
public final class Bridge {
    private static int calls;
    public static String protocol() { return "1/4.2.1/2.13.18"; }
    public static int calls() { return calls; }
    public static Object attach(Object context, String lease, String protocol) {
        calls++;
        throw new AssertionError("unexpected attachment");
    }
    public static void detach(Object context, String lease) { calls++; }
}
