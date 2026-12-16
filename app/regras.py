"""Regras de negócio do seguro paramétrico: contém a lógica de negócio pura,
sem I/O de rede ou banco. Por ser pura, é testável.

Resumo: lê a carteira, identifica municípios suspeitos e decide, para cada
apólice, entre INDENIZAR, ALERTA, CONFERENCIA_MANUAL ou SEM_ACAO. Usa Decimal
em valores monetários e em milímetros para comparações exatas.
"""
import csv
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

LIMITE_SUSPEITO_C = 3.0
FRACAO_ALERTA = Decimal("1.2")
PREVISAO_ALERTA_MM = Decimal("5")

INDENIZAR = "INDENIZAR"
ALERTA = "ALERTA"
CONFERENCIA = "CONFERENCIA_MANUAL"
SEM_ACAO = "SEM_ACAO"


@dataclass(frozen=True)
class Apolice:
    apolice: str
    municipio: str
    uf: str
    latitude: float
    longitude: float
    cultura: str
    limite_chuva_mm: Decimal
    valor_segurado: Decimal
    fator: Decimal


@dataclass(frozen=True)
class Decisao:
    apolice: str
    municipio: str
    decisao: str
    valor: Decimal | None
    motivo: str


def carregar_carteira(caminho: Path) -> list[Apolice]:
    """Lê o CSV da carteira; cada linha é uma apólice."""
    with open(caminho, newline="", encoding="utf-8") as arq:
        return [
            Apolice(
                apolice=r["apolice"].strip(),
                municipio=r["municipio"].strip(),
                uf=r["uf"].strip(),
                latitude=float(r["latitude"]),
                longitude=float(r["longitude"]),
                cultura=r["cultura"].strip(),
                limite_chuva_mm=Decimal(r["limite_chuva_mm"]),
                valor_segurado=Decimal(r["valor_segurado"]),
                fator=Decimal(r["fator"]),
            )
            for r in csv.DictReader(arq)
        ]


def municipios_unicos(apolices: list[Apolice]) -> list[dict]:
    """Um registro por (município, UF), para consultar cada um uma única vez."""
    vistos: dict[tuple[str, str], dict] = {}
    for a in apolices:
        vistos.setdefault(
            (a.municipio, a.uf),
            {"nome": a.municipio, "uf": a.uf,
             "latitude": a.latitude, "longitude": a.longitude},
        )
    return list(vistos.values())


def e_suspeito(temp_open_meteo: float, temp_owm: float) -> bool:
    """Suspeito quando as temperaturas atuais diferem em mais de 3 °C."""
    return abs(temp_open_meteo - temp_owm) > LIMITE_SUSPEITO_C


def decidir(apolice: Apolice, clima: dict | None) -> Decisao:
    """Decide o destino de uma apólice a partir do clima do seu município.

    clima: None (sem registro) ou dict com status, suspeito,
    chuva_30d_mm e chuva_prevista_7d_mm.
    """
    if clima is None or clima.get("status") != "ok":
        return Decisao(apolice.apolice, apolice.municipio, CONFERENCIA, None,
                       "município sem coleta válida")
    if clima["suspeito"]:
        return Decisao(apolice.apolice, apolice.municipio, CONFERENCIA, None,
                       "temperaturas das duas fontes divergem acima de 3 °C")

    acumulado = Decimal(str(clima["chuva_30d_mm"]))
    previsto = Decimal(str(clima["chuva_prevista_7d_mm"]))
    limite = apolice.limite_chuva_mm

    if acumulado < limite:
        valor = (apolice.valor_segurado * apolice.fator).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP)
        return Decisao(apolice.apolice, apolice.municipio, INDENIZAR, valor,
                       f"chuva acumulada {acumulado} mm abaixo do limite {limite} mm")

    if acumulado <= limite * FRACAO_ALERTA and previsto < PREVISAO_ALERTA_MM:
        return Decisao(apolice.apolice, apolice.municipio, ALERTA, None,
                       f"chuva {acumulado} mm a até 20% do gatilho; previsão {previsto} mm")

    return Decisao(apolice.apolice, apolice.municipio, SEM_ACAO, None,
                   "gatilho não atingido")