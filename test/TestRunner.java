import java.util.ArrayList;
import java.util.List;

/**
 * Minimal test runner (no external dependencies).
 * Usage: java -Dfailover.quiet=true -cp classes TestRunner
 */
public class TestRunner {

    interface Test {
        void run() throws Exception;
    }

    private static class Case {
        final String name;
        final Test test;
        Case(String name, Test test) { this.name = name; this.test = test; }
    }

    private static final List<Case> cases = new ArrayList<>();
    private static int passed = 0;
    private static int failed = 0;

    public static void add(String name, Test test) {
        cases.add(new Case(name, test));
    }

    public static void main(String[] args) throws Exception {
        FailoverTests.register();

        System.out.println("=== Failover Test Suite ===");
        System.out.println("Tests: " + cases.size());
        System.out.println();

        for (Case c : cases) {
            long start = System.nanoTime();
            try {
                c.test.run();
                passed++;
                System.out.println("PASS  " + c.name
                        + "  (" + String.format("%.0f", (System.nanoTime() - start) / 1e6) + " ms)");
            } catch (Throwable t) {
                failed++;
                System.out.println("FAIL  " + c.name + "  -> " + t);
                t.printStackTrace(System.out);
            }
        }

        System.out.println();
        System.out.println("=== RESULT: " + passed + " passed, " + failed + " failed ===");
        System.exit(failed == 0 ? 0 : 1);
    }
}
