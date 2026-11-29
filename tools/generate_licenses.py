"""Write the dependency license notices to python/licenses/, as wheel and sdist builds do.

Builds generate the notices themselves. Run this to inspect them, or to stage them for a
package that does not come from a wheel or a native archive.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "python"))

from _licenses import ensure_bundle

ROOT = Path(__file__).resolve().parent.parent

if __name__ == "__main__":
    if len(sys.argv) != 1:
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} (takes no arguments)")
    print(ensure_bundle(ROOT))
