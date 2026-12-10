"""Custom OpenLineage extractor for the existing M5 TaskFlow DAG in CI fixtures."""

# Airflow/OpenLineage are installed in the pinned CI lineage image, not the local project venv.
# mypy: disable-error-code=import-not-found

from __future__ import annotations

from airflow.providers.openlineage.extractors import OperatorLineage
from airflow.providers.openlineage.extractors.base import BaseExtractor
from openlineage.client.run import Dataset

from dataforge.soak.m8_lineage import CI_FIXTURE_NAMESPACE, datasets_for_task


class M8SoakLineageExtractor(BaseExtractor):  # type: ignore[misc]
    """Attach deterministic local fixture table edges to Airflow's TaskFlow operators."""

    @classmethod
    def get_operator_classnames(cls) -> list[str]:
        return [
            "airflow.providers.standard.operators.python.PythonOperator",
            "airflow.providers.standard.decorators.python._PythonDecoratedOperator",
        ]

    def _execute_extraction(self) -> OperatorLineage:
        task = self.operator
        edge = datasets_for_task(str(task.task_id))
        return OperatorLineage(
            inputs=[Dataset(namespace=CI_FIXTURE_NAMESPACE, name=name) for name in edge.inputs],
            outputs=[Dataset(namespace=CI_FIXTURE_NAMESPACE, name=name) for name in edge.outputs],
        )
