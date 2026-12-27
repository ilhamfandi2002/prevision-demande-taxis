import os
import sys
from pathlib import Path

import pytest

RACINE = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(RACINE / "src"), str(RACINE / "scripts")]
os.environ.setdefault("SEL_PSEUDONYME", "sel-de-test")


@pytest.fixture(scope="session")
def spark():
    from commun import creer_spark
    s = creer_spark("tests")
    yield s
    s.stop()
