"""Indicadores técnicos em Python puro (sem pandas): fáceis de testar e de explicar.

Todas as funções recebem a lista de fechamentos em ordem cronológica e devolvem uma lista do mesmo
tamanho, com None onde ainda não há histórico suficiente.
"""
from __future__ import annotations

from math import sqrt


def sma(valores: list[float], n: int) -> list[float | None]:
    """Média móvel simples dos últimos n valores."""
    saida: list[float | None] = [None] * len(valores)
    for i in range(n - 1, len(valores)):
        saida[i] = sum(valores[i - n + 1:i + 1]) / n
    return saida


def ema(valores: list[float], n: int) -> list[float | None]:
    """Média móvel exponencial; a semente é a SMA dos n primeiros valores."""
    saida: list[float | None] = [None] * len(valores)
    if len(valores) < n:
        return saida
    k = 2 / (n + 1)
    atual = sum(valores[:n]) / n
    saida[n - 1] = atual
    for i in range(n, len(valores)):
        atual = valores[i] * k + atual * (1 - k)
        saida[i] = atual
    return saida


def _rsi_de(media_ganho: float, media_perda: float) -> float:
    if media_perda == 0:
        return 100.0 if media_ganho > 0 else 50.0
    return 100 - 100 / (1 + media_ganho / media_perda)


def rsi(valores: list[float], n: int = 14) -> list[float | None]:
    """RSI de Wilder: média simples nos n primeiros movimentos e suavização de Wilder depois."""
    saida: list[float | None] = [None] * len(valores)
    if len(valores) <= n:
        return saida
    ganhos, perdas = [], []
    for i in range(1, n + 1):
        d = valores[i] - valores[i - 1]
        ganhos.append(max(d, 0.0))
        perdas.append(max(-d, 0.0))
    mg, mp = sum(ganhos) / n, sum(perdas) / n
    saida[n] = _rsi_de(mg, mp)
    for i in range(n + 1, len(valores)):
        d = valores[i] - valores[i - 1]
        mg = (mg * (n - 1) + max(d, 0.0)) / n
        mp = (mp * (n - 1) + max(-d, 0.0)) / n
        saida[i] = _rsi_de(mg, mp)
    return saida


def bollinger(valores: list[float], n: int = 20, k: float = 2.0):
    """Bandas de Bollinger: (média, superior, inferior), com desvio-padrão populacional."""
    media = [None] * len(valores)
    sup = [None] * len(valores)
    inf = [None] * len(valores)
    for i in range(n - 1, len(valores)):
        janela = valores[i - n + 1:i + 1]
        m = sum(janela) / n
        dp = sqrt(sum((x - m) ** 2 for x in janela) / n)
        media[i], sup[i], inf[i] = m, m + k * dp, m - k * dp
    return media, sup, inf


def calcular_todos(fechamentos: list[float]) -> list[dict]:
    """Um dicionário de indicadores por dia (mesma ordem/tamanho da entrada)."""
    s20, s50 = sma(fechamentos, 20), sma(fechamentos, 50)
    e12, e26 = ema(fechamentos, 12), ema(fechamentos, 26)
    r14 = rsi(fechamentos, 14)
    bm, bs, bi = bollinger(fechamentos, 20, 2.0)
    return [
        {"sma_20": s20[i], "sma_50": s50[i], "ema_12": e12[i], "ema_26": e26[i],
         "rsi_14": r14[i], "bb_media": bm[i], "bb_sup": bs[i], "bb_inf": bi[i]}
        for i in range(len(fechamentos))
    ]
