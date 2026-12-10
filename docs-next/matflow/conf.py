import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common import configure
configure("MatFlow", globals())
shared_docs_snapshot = "_shared"
