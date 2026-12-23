"""Configuração via variáveis de ambiente (todas com padrão). Nenhum segredo no código."""
from __future__ import annotations

import os
from dataclasses import dataclass

TIMEZONE = "America/Sao_Paulo"
POSTGRES_CONN_ID = "postgres_financeiro"          # criada pelo serviço airflow-init
HOSTS_BINANCE = ("https://api.binance.com", "https://data-api.binance.vision")
ATIVOS_PADRAO = "BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT"


@dataclass(frozen=True)
class Limites:
    """Parâmetros das regras de alerta."""
    rsi_alto: float = 70.0
    rsi_baixo: float = 30.0
    variacao_pct: float = 8.0      # variação diária (%) considerada forte
    janela_dias: int = 3           # quantos dias recentes são avaliados a cada execução


def limites_do_ambiente() -> Limites:
    return Limites(
        rsi_alto=float(os.environ.get("RSI_ALTO", "70")),
        rsi_baixo=float(os.environ.get("RSI_BAIXO", "30")),
        variacao_pct=float(os.environ.get("VARIACAO_ALERTA_PCT", "8")),
        janela_dias=int(os.environ.get("ALERTA_JANELA_DIAS", "3")),
    )


def hosts_binance() -> tuple[str, ...]:
    """Hosts da API, em ordem de tentativa. BINANCE_HOSTS permite simular uma queda (veja o README)."""
    bruto = os.environ.get("BINANCE_HOSTS", "").strip()
    return tuple(h.strip().rstrip("/") for h in bruto.split(",") if h.strip()) or HOSTS_BINANCE


def dias_backfill() -> int:
    return int(os.environ.get("DIAS_BACKFILL", "400"))


def parse_ativos(texto: str) -> list[str]:
    """'btcusdt; ethusdt,BTCUSDT' -> ['BTCUSDT', 'ETHUSDT'] (maiúsculas, sem duplicados, ordem mantida)."""
    itens = [a.strip().upper() for a in texto.replace(";", ",").split(",") if a.strip()]
    return list(dict.fromkeys(itens))
