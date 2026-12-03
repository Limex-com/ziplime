import json
import logging
from pathlib import Path

import pytest
from pydantic import ValidationError

from ziplime.core.algorithm_file import AlgorithmFile


def write_algorithm(path: Path) -> None:
    path.write_text(
        "from pydantic import BaseModel\n"
        "from ziplime.config.base_algorithm_config import BaseAlgorithmConfig\n"
        "\n"
        "class EquityToTrade(BaseModel):\n"
        "    symbol: str\n"
        "    target_percentage: float\n"
        "\n"
        "class AlgorithmConfig(BaseAlgorithmConfig):\n"
        "    currency: str\n"
        "    equities_to_trade: list[EquityToTrade]\n"
    )


def test_algorithm_file_parses_custom_nested_configuration(tmp_path: Path):
    algorithm_file = tmp_path / "algorithm.py"
    config_file = tmp_path / "config.json"
    write_algorithm(algorithm_file)
    config_file.write_text(json.dumps({
        "currency": "USD",
        "equities_to_trade": [
            {"symbol": "AAPL", "target_percentage": 10},
            {"symbol": "NVDA", "target_percentage": 25.5},
        ],
    }))

    algorithm = AlgorithmFile(
        algorithm_file=str(algorithm_file),
        algorithm_config_file=str(config_file),
    )

    assert algorithm.config.currency == "USD"
    assert [(item.symbol, item.target_percentage) for item in algorithm.config.equities_to_trade] == [
        ("AAPL", 10.0),
        ("NVDA", 25.5),
    ]


def test_algorithm_file_warns_when_config_is_omitted(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    algorithm_file = tmp_path / "algorithm.py"
    algorithm_file.write_text(
        "from ziplime.config.base_algorithm_config import BaseAlgorithmConfig\n"
        "\n"
        "class AlgorithmConfig(BaseAlgorithmConfig):\n"
        "    currency: str = 'USD'\n"
    )

    logger = logging.getLogger(__name__)
    algorithm = AlgorithmFile(str(algorithm_file), logger=logger)
    assert algorithm.config.currency == "USD"
    assert "Using AlgorithmConfig defaults where available" in caplog.text

    config_file = tmp_path / "empty.json"
    config_file.write_text("{}")
    bare_algorithm = tmp_path / "bare.py"
    bare_algorithm.write_text("")
    caplog.clear()

    assert AlgorithmFile(str(algorithm_file), logger=logger, config={}).config.currency == "USD"
    assert AlgorithmFile(str(algorithm_file), str(config_file), logger=logger).config.currency == "USD"
    AlgorithmFile(str(bare_algorithm), logger=logger)
    assert not caplog.records


def test_algorithm_file_validates_required_fields_without_config_file(tmp_path: Path):
    algorithm_file = tmp_path / "algorithm.py"
    write_algorithm(algorithm_file)

    with pytest.raises(ValidationError) as error:
        AlgorithmFile(str(algorithm_file))
    assert {issue["loc"] for issue in error.value.errors()} == {("currency",), ("equities_to_trade",)}
