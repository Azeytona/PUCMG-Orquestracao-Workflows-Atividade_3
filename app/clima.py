"""Clientes das APIs de clima (Open-Meteo e OpenWeatherMap).

Resumo: consulta as duas fontes para um município e devolve chuva acumulada,
chuva prevista e temperatura atual. Erros viram ErroFonte sem expor URL
nem chave de API (from None evita encadear a exceção original).
ErroDefinitivo é uma ErroFonte que não se resolve com nova tentativa.
"""
from datetime import date, timedelta

import requests

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OWM_URL = "https://api.openweathermap.org/data/2.5/weather"
TIMEOUT_S = 15


class ErroFonte(RuntimeError):
    """Falha de uma fonte externa, com mensagem segura para log."""


class ErroDefinitivo(ErroFonte):
    """Falha de formato ou de série: nova tentativa não a corrige."""


def _status(exc: requests.RequestException) -> str:
    resp = getattr(exc, "response", None)
    return str(resp.status_code) if resp is not None else type(exc).__name__


def _get_json(url: str, params: dict, nome: str) -> dict:
    try:
        resp = requests.get(url, params=params, timeout=TIMEOUT_S)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise ErroFonte(f"{nome} indisponível ({_status(exc)})") from None
    try:
        return resp.json()
    except ValueError:
        raise ErroFonte(f"{nome} retornou resposta inválida") from None


def consultar_open_meteo(lat: float, lon: float, ref: date) -> dict:
    """Chuva dos 30 dias anteriores a ref, chuva de ref até ref+6 e temperatura atual."""
    params = {
        "latitude": lat,
        "longitude": lon,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": 30,
        "forecast_days": 7,
        "timezone": "America/Sao_Paulo",
    }
    dados = _get_json(OPEN_METEO_URL, params, "Open-Meteo")
    try:
        datas = [date.fromisoformat(d) for d in dados["daily"]["time"]]
        chuvas = dados["daily"]["precipitation_sum"]
        temp = float(dados["current"]["temperature_2m"])
    except (KeyError, TypeError, ValueError):
        raise ErroDefinitivo("Open-Meteo retornou formato inesperado") from None

    passado = [c for d, c in zip(datas, chuvas)
               if ref - timedelta(days=30) <= d < ref]
    previsto = [c for d, c in zip(datas, chuvas)
                if ref <= d <= ref + timedelta(days=6)]
    if len(passado) != 30 or len(previsto) != 7 or any(c is None for c in passado + previsto):
        raise ErroDefinitivo("Open-Meteo retornou série incompleta")

    return {
        "chuva_30d_mm": round(sum(passado), 2),
        "chuva_prevista_7d_mm": round(sum(previsto), 2),
        "temp_open_meteo": temp,
    }


def consultar_owm(lat: float, lon: float, api_key: str) -> float:
    """Temperatura atual em °C pelo OpenWeatherMap (units=metric)."""
    params = {"lat": lat, "lon": lon, "units": "metric", "appid": api_key}
    dados = _get_json(OWM_URL, params, "OpenWeatherMap")
    try:
        return float(dados["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise ErroDefinitivo("OpenWeatherMap retornou formato inesperado") from None