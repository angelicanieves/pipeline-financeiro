"""Portão de qualidade da camada Silver: dado ruim falha a task ANTES de virar indicador."""
from __future__ import annotations

from datetime import timedelta
from decimal import Decimal


class ErroQualidade(ValueError):
    """A série de velas não passou nas verificações."""


def validar_serie(candles: list[dict]) -> None:
    """Levanta ErroQualidade se houver duplicidade, lacuna de datas, preço inválido ou OHLC incoerente."""
    if not candles:
        raise ErroQualidade("série vazia")

    problemas: list[str] = []
    for i, c in enumerate(candles):
        d = c["data"]
        if i > 0:
            salto = (d - candles[i - 1]["data"]).days
            if salto == 0:
                problemas.append(f"{d}: vela duplicada")
            elif salto < 0:
                problemas.append(f"{d}: fora de ordem")
            elif salto > 1:
                problemas.append(f"lacuna de {salto - 1} dia(s) antes de {d}")
        for campo in ("abertura", "maxima", "minima", "fechamento"):
            if c[campo] <= Decimal("0"):
                problemas.append(f"{d}: {campo} não positivo")
        if c["volume"] < Decimal("0"):
            problemas.append(f"{d}: volume negativo")
        if c["maxima"] < max(c["abertura"], c["fechamento"], c["minima"]) or \
           c["minima"] > min(c["abertura"], c["fechamento"], c["maxima"]):
            problemas.append(f"{d}: OHLC incoerente (máxima/mínima)")

    if problemas:
        raise ErroQualidade(f"{len(problemas)} problema(s): " + "; ".join(problemas[:8]))
