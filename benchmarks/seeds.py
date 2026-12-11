"""Replay lifecycle and fault-injection tests with independent Hypothesis executors."""
import subprocess
import sys
import unittest
from pathlib import Path

if len(sys.argv) == 1:
    for number in (17, 12345, 20261212):
        subprocess.run([sys.executable, __file__, str(number)], check=True)
else:
    sys.path[:0] = [str(Path.cwd()), str(Path("tests").resolve())]
    from hypothesis import seed
    from test_properties import Lifecycle, Properties

    number = int(sys.argv[1])
    seed(number)(Lifecycle)
    cases = [Lifecycle.TestCase()]
    for method in ("test_local_commit", "test_partial_write_resume", "test_unknown", "test_atomic_files"):
        seed(number)(getattr(Properties, method))
        cases.append(Properties(method))
    print(f"Seed {number}", flush=True)
    result = unittest.TextTestRunner().run(unittest.TestSuite(cases))
    sys.exit(0 if result.wasSuccessful() else 1)
