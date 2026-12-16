"""Testes de fronteira das regras de negócio. Execute com: python -m pytest tests/"""
from decimal import Decimal

from app import regras
from app.regras import Apolice, decidir


def apolice(limite="150", valor="10000", fator="0.5"):
    return Apolice("A1", "Município X", "MG", -19.0, -44.0, "soja",
                   Decimal(limite), Decimal(valor), Decimal(fator))


def clima(acumulado, previsto=0, suspeito=False):
    return {"status": "ok", "suspeito": suspeito,
            "chuva_30d_mm": acumulado, "chuva_prevista_7d_mm": previsto}


def test_acumulado_igual_ao_limite_nao_indeniza():
    assert decidir(apolice(), clima(150)).decisao == regras.ALERTA


def test_acumulado_em_120_por_cento_ainda_e_alerta():
    assert decidir(apolice(), clima(180)).decisao == regras.ALERTA


def test_acumulado_acima_de_120_por_cento_e_sem_acao():
    assert decidir(apolice(), clima(180.01)).decisao == regras.SEM_ACAO


def test_previsao_de_5mm_nao_gera_alerta():
    assert decidir(apolice(), clima(160, previsto=5)).decisao == regras.SEM_ACAO


def test_abaixo_do_limite_indeniza_com_valor_em_centavos():
    d = decidir(apolice(), clima(100))
    assert d.decisao == regras.INDENIZAR
    assert d.valor == Decimal("5000.00")


def test_divergencia_de_exatamente_3_graus_nao_e_suspeita():
    assert regras.e_suspeito(20.0, 23.0) is False


def test_divergencia_acima_de_3_graus_e_suspeita():
    assert regras.e_suspeito(20.0, 23.1) is True


def test_suspeito_com_chuva_abaixo_do_limite_vai_para_conferencia():
    assert decidir(apolice(), clima(100, suspeito=True)).decisao == regras.CONFERENCIA