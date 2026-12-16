"""Pipeline 2: cálculo de indenizações e alertas.

Resumo: sem agendamento próprio, é disparado pela Automation quando a coleta
termina com sucesso. Confere o status no banco, decide cada apólice (indenizar,
alertar, conferência manual ou sem ação), grava o resultado por data e registra
no log as indenizações e os alertas. A coleta é localizada por (município, UF).
"""
from collections import Counter
from datetime import date

from prefect import flow, get_run_logger
from prefect.variables import Variable

from app import db, regras
from app.config import CARTEIRA_PATH
from app.coleta import VARIAVEL_REF


@flow(name="indenizacao-diaria")
def indenizacao_diaria(data_ref: date | None = None) -> dict:
    log = get_run_logger()

    if data_ref is None:
        valor = Variable.get(VARIAVEL_REF, default=None)
        if valor is None:
            raise RuntimeError("Data de referência da coleta não encontrada.")
        data_ref = date.fromisoformat(valor)

    engine = db.get_engine()
    if db.ler_status_execucao(engine, data_ref) != "sucesso":
        raise RuntimeError(
            f"Coleta de {data_ref} não concluiu com sucesso; indenização não executada.")

    clima_dia = db.ler_coleta(engine, data_ref)
    apolices = regras.carregar_carteira(CARTEIRA_PATH)
    decisoes = [
        regras.decidir(a, clima_dia.get((a.municipio, a.uf)))
        for a in apolices
    ]
    db.gravar_decisoes(engine, data_ref, decisoes)

    for d in decisoes:
        if d.decisao == regras.INDENIZAR:
            log.info("INDENIZAR apólice=%s município=%s valor=R$ %s",
                     d.apolice, d.municipio, d.valor)
        elif d.decisao == regras.ALERTA:
            log.warning("ALERTA apólice=%s município=%s motivo=%s",
                        d.apolice, d.municipio, d.motivo)
        elif d.decisao == regras.CONFERENCIA:
            log.warning("CONFERENCIA_MANUAL apólice=%s município=%s motivo=%s",
                        d.apolice, d.municipio, d.motivo)

    resumo = Counter(d.decisao for d in decisoes)
    log.info("Resumo %s: %s", data_ref, dict(resumo))
    return {"data_ref": data_ref.isoformat(), **resumo}