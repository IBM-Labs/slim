import com.github.nexmark.flink.generator.Perturb;
import java.util.SplittableRandom;

public class CheckPerturb {
  public static void main(String[] a) {
    long bad = 0, over = 0;
    for (long x = 0; x < (1L << 22); x++) { long y = Perturb.mixId(x); if (Perturb.unmixId(y) != x) bad++; if (y >>> 40 != 0) over++; }
    SplittableRandom r = new SplittableRandom(1);
    for (int i = 0; i < 10_000_000; i++) { long x = r.nextLong() & ((1L << 40) - 1); long y = Perturb.mixId(x); if (Perturb.unmixId(y) != x) bad++; if (y >>> 40 != 0) over++; }
    System.out.println("mixId: inverse fails " + bad + ", images >= 2^40 " + over + " (of " + ((1L << 22) + 10_000_000) + ")");
    long early = 0, min = Long.MAX_VALUE, max = 0; int n = 10_000_000;
    for (long e = 2; e < n + 2; e++) { long s = Perturb.earlyShiftMs(e); if (s > 0) { early++; min = Math.min(min, s); max = Math.max(max, s); } }
    System.out.printf("earlyShiftMs: %.4f of %d event ids shifted, shift in [%d, %d] ms%n", (double) early / n, n, min, max);
    if (bad != 0 || over != 0 || min < 1 || max > 3000) { System.out.println("CHECK FAILED"); System.exit(1); }
    System.out.println("CHECK OK");
  }
}
