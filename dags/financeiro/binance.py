"""Cliente das velas diárias (klines) da Binance. API pública, sem chave.

Resiliência: tenta api.binance.com e, se falhar por rede/bloqueio/5xx, o host de dados de mercado
data-api.binance.vision. Erros do tipo "símbolo inválido" (400) não são repetidos.
"""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from financeiro import config

SIMBOLO_VALIDO = re.compile(r"^[A-Z0-9]{5,20}$")
UM_DIA_MS = 86_400_000
LIMITE_POR_PAGINA = 1000
USER_AGENT = {"User-Agent": "Mozilla/5.0 (pipeline-financeiro-cripto)"}


class ErroAPI(Exception):
    """Erro de consulta tratado. `retentavel`: vale repetir? `trocar_host`: vale tentar o host alternativo?"""

    def __init__(self, mensagem: str, retentavel: bool = True, trocar_host: bool = True):
        super().__init__(mensagem)
        self.retentavel = retentavel
        self.trocar_host = trocar_host


def _get_json(host: str, caminho: str, params: dict):
    import requests

    resposta, erro_rede = None, None
    try:
        resposta = requests.get(f"{host}{caminho}", params=params, headers=USER_AGENT, timeout=15)
    except requests.RequestException as exc:
        erro_rede = f"{host}: falha de rede ({type(exc).__name__})"
    if erro_rede:
        raise ErroAPI(erro_rede, retentavel=True, trocar_host=True)

    codigo = resposta.status_code
    if codigo >= 400:
        definitivo = codigo in (400, 404)          # símbolo inexistente/parâmetro inválido
        raise ErroAPI(f"{host}: HTTP {codigo}", retentavel=not definitivo, trocar_host=not definitivo)

    dados, json_ok = None, True
    try:
        dados = resposta.json()
    except ValueError:
        json_ok = False
    if not json_ok or not isinstance(dados, list):
        raise ErroAPI(f"{host}: resposta inesperada", retentavel=True, trocar_host=True)
    return dados


def buscar_klines(simbolo: str, inicio_ms: int, hosts=None, limite: int = LIMITE_POR_PAGINA):
    """Uma página de klines diários a partir de `inicio_ms`. Devolve (klines, host_que_respondeu)."""
    if not SIMBOLO_VALIDO.match(simbolo):
        raise ErroAPI(f"Símbolo inválido: {simbolo!r}", retentavel=False, trocar_host=False)

    hosts = hosts or config.hosts_binance()
    ultimo = None
    for host in hosts:
        try:
            klines = _get_json(host, "/api/v3/klines", {
                "symbol": simbolo, "interval": "1d", "startTime": inicio_ms, "limit": limite,
            })
        except ErroAPI as erro:
            if not erro.trocar_host:
                raise
            ultimo = erro            # tenta o próximo host
            continue
        return klines, host
    raise ultimo


def calcular_inicio_ms(ultima_data: date | None, hoje_utc: date, dias_backfill: int) -> int:
    """Incremental: começa no dia seguinte ao último gravado; na 1ª execução, volta `dias_backfill` dias."""
    inicio = (ultima_data + timedelta(days=1)) if ultima_data else (hoje_utc - timedelta(days=dias_backfill))
    return int(datetime(inicio.year, inicio.month, inicio.day, tzinfo=timezone.utc).timestamp() * 1000)


def coletar_velas_fechadas(simbolo: str, inicio_ms: int, agora_ms: int, hosts=None, max_paginas: int = 10):
    """Percorre as páginas e devolve só velas JÁ FECHADAS (a vela do dia corrente ainda muda)."""
    velas, host_usado = [], None
    for _ in range(max_paginas):
        klines, host_usado = buscar_klines(simbolo, inicio_ms, hosts)
        for k in klines:
            if len(k) < 7:
                raise ErroAPI("kline com formato inesperado", retentavel=False, trocar_host=False)
            if int(k[6]) < agora_ms:                       # closeTime no passado = vela fechada
                velas.append(k)
        if len(klines) < LIMITE_POR_PAGINA:
            break
        inicio_ms = int(klines[-1][0]) + UM_DIA_MS
    return velas, host_usado


def data_da_vela(kline: list) -> date:
    return datetime.fromtimestamp(int(kline[0]) / 1000, tz=timezone.utc).date()


def para_candle(kline: list) -> dict:
    """kline cru -> candle tipado (usado na promoção bronze -> silver)."""
    return {
        "data": data_da_vela(kline),
        "abertura": Decimal(str(kline[1])), "maxima": Decimal(str(kline[2])),
        "minima": Decimal(str(kline[3])), "fechamento": Decimal(str(kline[4])),
        "volume": Decimal(str(kline[5])),
    }
