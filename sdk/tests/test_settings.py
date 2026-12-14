import pytest

from obs_sdk.settings import ObsSettings, SettingsError

BASE = {
    "AIRFLOW__OBS__AWS_REGION": "us-east-1",
    "AIRFLOW__OBS__REDSHIFT_WORKGROUP": "obs-poc",
    "AIRFLOW__OBS__REDSHIFT_DATABASE": "analytics",
}


def test_reads_required_and_optional_settings() -> None:
    settings = ObsSettings.from_env({**BASE, "AIRFLOW__OBS__MWAA_ENVIRONMENT_NAME": "obs-poc"})
    assert settings.redshift_workgroup == "obs-poc"
    assert settings.task_log_group == "airflow-obs-poc-Task"
    assert settings.airflow_base_url is None
    assert settings.statement_timeout_seconds == 60.0


def test_missing_required_setting_names_the_variable() -> None:
    env = dict(BASE)
    del env["AIRFLOW__OBS__REDSHIFT_DATABASE"]
    with pytest.raises(SettingsError, match="AIRFLOW__OBS__REDSHIFT_DATABASE"):
        ObsSettings.from_env(env)


@pytest.mark.parametrize(
    ("extra", "expected"),
    [
        ({"AIRFLOW__WEBSERVER__BASE_URL": "https://abc.airflow.amazonaws.com/"}, "https://abc.airflow.amazonaws.com"),
        ({"AIRFLOW__WEBSERVER__BASE_URL": "abc.airflow.amazonaws.com"}, "https://abc.airflow.amazonaws.com"),
        (
            {"AIRFLOW__API__BASE_URL": "http://localhost:8080", "AIRFLOW__WEBSERVER__BASE_URL": "https://abc.example"},
            "https://abc.example",
        ),
        ({"AIRFLOW__OBS__AIRFLOW_BASE_URL": "https://override", "AIRFLOW__API__BASE_URL": "https://api"}, "https://override"),
        ({"AIRFLOW__API__BASE_URL": "http://127.0.0.1:8080"}, None),
    ],
)
def test_airflow_base_url_resolution(extra: dict, expected: str | None) -> None:
    assert ObsSettings.from_env({**BASE, **extra}).airflow_base_url == expected
