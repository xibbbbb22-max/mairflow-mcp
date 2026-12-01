import pytest

from mairflow_mcp.config import AirflowConfig, ConfigError


def test_from_env_defaults() -> None:
    config = AirflowConfig.from_env({"AIRFLOW_BASE_URL": "http://localhost:8080/"})
    assert config.base_url == "http://localhost:8080"
    assert config.username is None
    assert config.verify_ssl is True
    assert config.timeout == 30.0
    assert config.read_only is False


def test_from_env_full() -> None:
    config = AirflowConfig.from_env(
        {
            "AIRFLOW_BASE_URL": "https://airflow.example.com/api/v2",
            "AIRFLOW_USERNAME": "admin",
            "AIRFLOW_PASSWORD": "secret",
            "AIRFLOW_VERIFY_SSL": "false",
            "AIRFLOW_TIMEOUT": "5",
            "MAIRFLOW_READ_ONLY": "yes",
        }
    )
    assert config.base_url == "https://airflow.example.com"
    assert config.has_credentials
    assert config.verify_ssl is False
    assert config.timeout == 5.0
    assert config.read_only is True


@pytest.mark.parametrize(
    "env, message",
    [
        ({}, "AIRFLOW_BASE_URL is required"),
        ({"AIRFLOW_BASE_URL": "localhost:8080"}, "must start with http"),
        ({"AIRFLOW_BASE_URL": "http://x", "AIRFLOW_USERNAME": "admin"}, "must be set together"),
        ({"AIRFLOW_BASE_URL": "http://x", "AIRFLOW_TIMEOUT": "abc"}, "AIRFLOW_TIMEOUT"),
        ({"AIRFLOW_BASE_URL": "http://x", "MAIRFLOW_READ_ONLY": "maybe"}, "MAIRFLOW_READ_ONLY"),
    ],
)
def test_from_env_errors(env: dict[str, str], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        AirflowConfig.from_env(env)
