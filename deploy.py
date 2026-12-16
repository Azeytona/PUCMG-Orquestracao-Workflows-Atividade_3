"""Deploy dos pipelines e configuração da infraestrutura do Prefect.

Resumo: prepara o work pool Docker (image_pull_policy IfNotPresent) e o limite
de concorrência api-clima, registra os deployments de coleta (cron diário 06:00,
America/Sao_Paulo) e de indenização (sem agenda) e cria a Automation que dispara
a indenização quando a coleta conclui. Reexecutar é seguro: o work pool, o limite
e a Automation são atualizados ou substituídos, sem duplicar.
"""
import asyncio
from datetime import timedelta

from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate, WorkPoolUpdate
from prefect.client.schemas.schedules import CronSchedule
from prefect.events.actions import RunDeployment
from prefect.events.schemas.automations import AutomationCore, EventTrigger
from prefect.exceptions import ObjectNotFound
from prefect_docker.worker import DockerWorker

from app.coleta import coleta_clima_diaria
from app.config import IMAGEM, REDE_DOCKER, WORK_POOL
from app.indenizacao import indenizacao_diaria

NOME_AUTOMATION = "indenizacao-apos-coleta-ok"
TAG_API_CLIMA = "api-clima"
LIMITE_API_CLIMA = 10

JOB_VARIABLES = {
    "networks": [REDE_DOCKER],
}


async def _garantir_work_pool() -> None:
    """Cria o work pool se não existir e define image_pull_policy como IfNotPresent."""
    async with get_client() as client:
        padrao = DockerWorker.get_default_base_job_template()
        try:
            pool = await client.read_work_pool(WORK_POOL)
            template = pool.base_job_template or padrao
        except ObjectNotFound:
            await client.create_work_pool(
                WorkPoolCreate(name=WORK_POOL, type="docker", base_job_template=padrao)
            )
            template = padrao

        props = template.setdefault("variables", {}).setdefault("properties", {})
        props.setdefault("image_pull_policy", {"type": "string"})["default"] = "IfNotPresent"

        await client.update_work_pool(
            WORK_POOL, WorkPoolUpdate(base_job_template=template)
        )


async def _garantir_limite_api() -> None:
    """Garante que a tag api-clima tenha o limite LIMITE_API_CLIMA."""
    async with get_client() as client:
        try:
            limite = await client.read_concurrency_limit_by_tag(TAG_API_CLIMA)
            if limite.concurrency_limit != LIMITE_API_CLIMA:
                await client.delete_concurrency_limit_by_tag(TAG_API_CLIMA)
                await client.create_concurrency_limit(TAG_API_CLIMA, LIMITE_API_CLIMA)
        except ObjectNotFound:
            await client.create_concurrency_limit(TAG_API_CLIMA, LIMITE_API_CLIMA)


async def _criar_automation(dep_coleta, dep_indenizacao) -> None:
    """Substitui a Automation existente pelo gatilho de coleta concluída."""
    async with get_client() as client:
        for existente in await client.read_automations_by_name(NOME_AUTOMATION):
            await client.delete_automation(existente.id)

        automation = AutomationCore(
            name=NOME_AUTOMATION,
            description="Dispara a indenização somente quando a coleta conclui com sucesso.",
            enabled=True,
            trigger=EventTrigger(
                expect={"prefect.flow-run.Completed"},
                match_related={
                    "prefect.resource.role": "deployment",
                    "prefect.resource.id": f"prefect.deployment.{dep_coleta}",
                },
                posture="Reactive",
                threshold=1,
                within=timedelta(0),
            ),
            actions=[RunDeployment(source="selected",
                                   deployment_id=dep_indenizacao,
                                   parameters={})],
        )
        await client.create_automation(automation)


def main() -> None:
    asyncio.run(_garantir_work_pool())
    asyncio.run(_garantir_limite_api())

    comum = dict(work_pool_name=WORK_POOL, image=IMAGEM, build=False, push=False,
                 job_variables=JOB_VARIABLES)

    dep_coleta = coleta_clima_diaria.deploy(
        name="coleta-clima-diaria",
        schedules=[CronSchedule(cron="0 6 * * *", timezone="America/Sao_Paulo")],
        **comum,
    )
    dep_indenizacao = indenizacao_diaria.deploy(name="indenizacao-diaria", **comum)

    asyncio.run(_criar_automation(dep_coleta, dep_indenizacao))
    print("Deployments e Automation criados.")


if __name__ == "__main__":
    main()