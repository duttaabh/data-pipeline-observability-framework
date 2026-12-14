#!/bin/bash
# MWAA startup script. MWAA runs it on every Airflow component before Airflow starts,
# and it must finish within 5 minutes.
#
# It installs open-source dbt (dbt-core + dbt-redshift) into its own virtualenv on the
# workers, so dbt's dependencies can't clash with Airflow's. This follows AWS's pattern in
# https://docs.aws.amazon.com/mwaa/latest/userguide/samples-dbt.html
#
# Exported variables are passed to Airflow processes on every component.
# Avoid `exit` and `set -e` at the top level of this script.

DBT_CORE_VERSION="1.12.8"
DBT_REDSHIFT_VERSION="1.11.2"
export DBT_VENV_PATH="/usr/local/airflow/python3-virtualenv/dbt-env"

if [[ "${MWAA_AIRFLOW_COMPONENT:-}" == "worker" ]]; then
  echo "Installing dbt-core ${DBT_CORE_VERSION} and dbt-redshift ${DBT_REDSHIFT_VERSION} into ${DBT_VENV_PATH}"
  venv_parent="$(dirname "${DBT_VENV_PATH}")"
  sudo mkdir -p "${venv_parent}"
  sudo chown "$(id -u):$(id -g)" "${venv_parent}"
  python3 -m venv "${DBT_VENV_PATH}"
  "${DBT_VENV_PATH}/bin/pip" install --quiet --upgrade pip
  "${DBT_VENV_PATH}/bin/pip" install --quiet \
    "dbt-core==${DBT_CORE_VERSION}" \
    "dbt-redshift==${DBT_REDSHIFT_VERSION}"
  "${DBT_VENV_PATH}/bin/dbt" --version
fi
