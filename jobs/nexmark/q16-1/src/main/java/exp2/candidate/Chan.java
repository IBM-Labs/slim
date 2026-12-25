// This file was generated with the assistance of AI Tool [Claude Code 2.1.286, model Claude Opus 5.5] by the SLIM pipeline.
package exp2.candidate;

/**
 * Pure function channel name -> code: the four hot names 0-3, "channel-N" (canonical decimal, N < 2^20) 4 + N, any
 * other name -1 (it then travels and is kept as a String). Routing key: the code, or a negative hash for other names.
 */
final class Chan {
    static int code(String s) {
        int n = s.length();
        if (n > 8 && s.startsWith("channel-")) {
            if (n > 17 || (s.charAt(8) == '0' && n > 9)) {
                return -1;
            }
            long v = 0;
            for (int i = 8; i < n; i++) {
                int d = s.charAt(i) - '0';
                if (d < 0 || d > 9) {
                    return -1;
                }
                v = v * 10 + d;
            }
            return v < (1 << 20) ? (int) v + 4 : -1;
        }
        switch (s) {
            case "Apple": return 0;
            case "Baidu": return 1;
            case "Facebook": return 2;
            case "Google": return 3;
            default: return -1;
        }
    }

    static String name(int code) {
        switch (code) {
            case 0: return "Apple";
            case 1: return "Baidu";
            case 2: return "Facebook";
            case 3: return "Google";
            default: return "channel-" + (code - 4);
        }
    }

    static int route(String s, int code) {
        return code >= 0 ? code : 0x80000000 | (s.hashCode() & 0x7fffffff);
    }
}
