import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from comum import Lakehouse, criar_sessao  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    sessao = criar_sessao()
    yield sessao
    sessao.stop()


@pytest.fixture
def lake(spark, tmp_path):
    return Lakehouse(spark, tmp_path / "lakehouse")


@pytest.fixture
def origem(tmp_path):
    pasta = tmp_path / "origem"
    pasta.mkdir()
    return pasta
