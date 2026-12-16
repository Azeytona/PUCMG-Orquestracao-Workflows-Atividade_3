"""Pipeline 1: coleta climática diária.

Resumo: consulta, em paralelo e uma única vez por município, Open-Meteo e
OpenWeatherMap. Municípios com falha são registrados sem interromper a
coleta. Se mais de 20% falharem, a coleta termina com falha e nada é
disparado. Em caso de sucesso, grava a data de referência em uma Variable
(dado pequeno) que a indenização lê. Erros de formato não são repetidos.
"""
from datetime import date

from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.variables import Variable

from app import clima, db, regras
from app.config import CARTEIRA_PATH, LIMITE_FALHA_PCT, hoje_sp

VARIAVEL_REF = "data_referencia_coleta"


def _repetir_se_transitorio(_task, _task_run, state) -> bool:
    """Só repete falhas transitórias; erros de formato ou série são definitivos."""
    exc = state.result(raise_on_failure=False)
    return not isinstance(exc, clima.ErroDefinitivo)


@task(
    name="capturar-municipio",
    retries=3,
    retry_delay_seconds=[10, 30, 60],
    retry_jitter_factor=0.2,
    retry_condition_fn=_repetir_se_transitorio,
      tags=["api-clima"],
)
def capturar_municipio(municipio: dict, ref: date) -> dict:
    api_key = Secret.load("openweathermap-api-key").get()
    om = clima.consultar_open_meteo(municipio["latitude"], municipio["longitude"], ref)
    temp_owm = clima.consultar_owm(municipio["latitude"], municipio["longitude"], api_key)
    return {
        "chuva_30d_mm": om["chuva_30d_mm"],
        "chuva_prevista_7d_mm": om["chuva_prevista_7d_mm"],
        "temp_open_meteo": om["temp_open_meteo"],
        "temp_owm": temp_owm,
    }


@flow(name="coleta-clima-diaria")
def coleta_clima_diaria(data_ref: date | None = None) -> dict:
    log = get_run_logger()
    ref = data_ref or hoje_sp()
    engine = db.get_engine()
    db.criar_schema(engine)

    municipios = regras.municipios_unicos(regras.carregar_carteira(CARTEIRA_PATH))
    total = len(municipios)
    if total == 0:
        raise RuntimeError("Carteira sem municípios.")

    futuros = {
        (m["nome"], m["uf"]): capturar_municipio.submit(m, ref)
        for m in municipios
    }

    linhas: list[dict] = []
    falhas = 0
    suspeitos = 0
    for (nome, uf), futuro in futuros.items():
        rotulo = f"{nome}/{uf}"
        futuro.wait()
        if futuro.state.is_completed():
            r = futuro.result()
            suspeito = regras.e_suspeito(r["temp_open_meteo"], r["temp_owm"])
            suspeitos += int(suspeito)
            if suspeito:
                log.warning("Município suspeito (divergência de temperatura): %s", rotulo)
            linhas.append({"municipio": nome, "uf": uf, "status": "ok",
                           "suspeito": suspeito, "erro": None, **r})
        else:
            falhas += 1
            motivo = (futuro.state.message or "falha desconhecida")[:500]
            log.error("Município com falha: %s - %s", rotulo, motivo)
            linhas.append({"municipio": nome, "uf": uf, "status": "falha",
                           "suspeito": False, "erro": motivo,
                           "chuva_30d_mm": None, "chuva_prevista_7d_mm": None,
                           "temp_open_meteo": None, "temp_owm": None})

    proporcao = falhas / total
    status = "falha" if proporcao > LIMITE_FALHA_PCT else "sucesso"

    db.gravar_coleta(engine, ref, linhas)
    db.gravar_execucao(engine, ref, status, total, falhas)
    log.info("Coleta %s: %d municípios, %d falhas, %d suspeitos",
             ref, total, falhas, suspeitos)

    if status == "falha":
        raise RuntimeError(
            f"Coleta abortada: {falhas}/{total} municípios falharam ({proporcao:.0%}), "
            f"acima do limite de {LIMITE_FALHA_PCT:.0%}. Problema provavelmente sistêmico."
        )

    Variable.set(VARIAVEL_REF, ref.isoformat(), overwrite=True)
    return {"data_ref": ref.isoformat(), "total": total,
            "falhas": falhas, "suspeitos": suspeitos}