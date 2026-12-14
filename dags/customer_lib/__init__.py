"""Helpers for the customer DAGs (customer_source_generator, customer_dimension, customer_orders).

Lives next to the DAG files and is listed in .airflowignore, so Airflow imports it as a package
but doesn't parse it for DAGs.
"""
