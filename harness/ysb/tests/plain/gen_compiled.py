#!/usr/bin/env python3
"""usage: gen_compiled.py CAMPAIGNS.csv OUT.java"""
import sys
rows = [l.rstrip("\n").split(",") for l in list(open(sys.argv[1]))[1:] if l.strip()]
with open(sys.argv[2], "w") as o:
    o.write("package exp2.candidate;\n\n/** VALIDATION ONLY: table A compiled into the job (harness/ysb/tests/plain/gen_compiled.py). */\n"
            "final class CompiledA {\n    static final String[][] MAP = {\n")
    o.writelines(f'        {{"{a}", "{c}"}},\n' for a, c in rows)
    o.write("    };\n\n    static java.util.Map<String, String> map() {\n        java.util.Map<String, String> m = new java.util.HashMap<>();\n"
            "        for (String[] r : MAP) m.put(r[0], r[1]);\n        return m;\n    }\n}\n")
