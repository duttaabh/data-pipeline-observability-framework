import os
import sys
from pathlib import Path

# Make `obs_infra` importable when pytest runs from the repo root or infra/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("JSII_SILENCE_WARNING_UNTESTED_NODE_VERSION", "1")
