import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pytest

from spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("bicing-tests")
    yield session
    session.stop()
