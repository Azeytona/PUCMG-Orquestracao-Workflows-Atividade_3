"""Configurações centrais do pipeline: centraliza configurações (caminho da carteira,
limite de falhas de 20%, nome do work pool, imagem e rede Docker).

Resumo: lê parâmetros de ambiente com valores padrão seguros e fornece a
data de hoje no fuso America/Sao_Paulo. Nenhum segredo é definido aqui.
"""
import os
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

FUSO = ZoneInfo("America/Sao_Paulo")
CARTEIRA_PATH = Path(os.getenv("CARTEIRA_PATH", "data/carteira.csv"))
LIMITE_FALHA_PCT = float(os.getenv("LIMITE_FALHA_PCT", "0.20"))
WORK_POOL = os.getenv("WORK_POOL", "calango-docker")
IMAGEM = os.getenv("IMAGEM_FLOWS", "calango-agro-flows:latest")
REDE_DOCKER = os.getenv("REDE_DOCKER", "calango-agro_default")


def hoje_sp() -> date:
    """Retorna a data atual no fuso de São Paulo."""
    return datetime.now(FUSO).date()