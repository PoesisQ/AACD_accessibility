from pathlib import Path

from pipeline_shared.foursquare_iceberg_api import (
    _dotenv_token,
    _validated_token,
)


def test_validated_token_requires_three_jwt_segments() -> None:
    token = "eyJabc.def.ghi"
    assert _validated_token(token) == token
    assert _validated_token("not-a-token") is None


def test_dotenv_token_uses_exact_variable_name(tmp_path: Path) -> None:
    path = tmp_path / ".env"
    path.write_text(
        "OTHER_TOKEN=eyJwrong.value.here\n"
        "FSQ_ICEBERG_TOKEN='eyJright.value.here'\n",
        encoding="utf-8",
    )
    assert _dotenv_token(path) == "eyJright.value.here"
