"""Acesso ao PostgreSQL (PostgresHook + Connection `postgres_financeiro`). Tudo idempotente (UPSERT)."""
from __future__ import annotations

import logging
from contextlib import contextmanager
from datetime import date

from financeiro.config import POSTGRES_CONN_ID

log = logging.getLogger(__name__)


@contextmanager
def transacao():
    """COMMIT se tudo correr bem, ROLLBACK em caso de erro."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID).get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


# ── bronze ───────────────────────────────────────────────────────────────────
def ultima_data_bronze(ativo: str) -> date | None:
    with transacao() as cur:
        cur.execute("SELECT MAX(data) FROM bronze_candles WHERE ativo = %s", (ativo,))
        return cur.fetchone()[0]


def upsert_bronze(ativo: str, klines: list[list], fonte: str, run_id: str, data_da_vela) -> int:
    from psycopg2.extras import Json

    sql = """
        INSERT INTO bronze_candles (ativo, data, payload, fonte, run_id)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (ativo, data) DO UPDATE SET
            payload = EXCLUDED.payload, fonte = EXCLUDED.fonte,
            run_id = EXCLUDED.run_id, ingerido_em = now()
    """
    with transacao() as cur:
        for k in klines:
            cur.execute(sql, (ativo, data_da_vela(k), Json(k), fonte, run_id))
    return len(klines)


def ler_bronze(ativo: str) -> list[list]:
    with transacao() as cur:
        cur.execute("SELECT payload FROM bronze_candles WHERE ativo = %s ORDER BY data", (ativo,))
        return [linha[0] for linha in cur.fetchall()]


# ── silver ───────────────────────────────────────────────────────────────────
def upsert_silver(ativo: str, candles: list[dict]) -> int:
    sql = """
        INSERT INTO silver_candles (ativo, data, abertura, maxima, minima, fechamento, volume)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (ativo, data) DO UPDATE SET
            abertura = EXCLUDED.abertura, maxima = EXCLUDED.maxima, minima = EXCLUDED.minima,
            fechamento = EXCLUDED.fechamento, volume = EXCLUDED.volume, validado_em = now()
    """
    with transacao() as cur:
        for c in candles:
            cur.execute(sql, (ativo, c["data"], c["abertura"], c["maxima"], c["minima"],
                              c["fechamento"], c["volume"]))
    return len(candles)


def ler_silver(ativo: str) -> list[dict]:
    with transacao() as cur:
        cur.execute("SELECT data, fechamento FROM silver_candles WHERE ativo = %s ORDER BY data", (ativo,))
        return [{"data": d, "fechamento": float(f)} for d, f in cur.fetchall()]


# ── gold ─────────────────────────────────────────────────────────────────────
def upsert_gold(ativo: str, linhas: list[dict]) -> int:
    sql = """
        INSERT INTO gold_indicadores
            (ativo, data, fechamento, sma_20, sma_50, ema_12, ema_26, rsi_14, bb_media, bb_sup, bb_inf)
        VALUES (%(ativo)s, %(data)s, %(fechamento)s, %(sma_20)s, %(sma_50)s, %(ema_12)s, %(ema_26)s,
                %(rsi_14)s, %(bb_media)s, %(bb_sup)s, %(bb_inf)s)
        ON CONFLICT (ativo, data) DO UPDATE SET
            fechamento = EXCLUDED.fechamento, sma_20 = EXCLUDED.sma_20, sma_50 = EXCLUDED.sma_50,
            ema_12 = EXCLUDED.ema_12, ema_26 = EXCLUDED.ema_26, rsi_14 = EXCLUDED.rsi_14,
            bb_media = EXCLUDED.bb_media, bb_sup = EXCLUDED.bb_sup, bb_inf = EXCLUDED.bb_inf,
            calculado_em = now()
    """
    with transacao() as cur:
        for linha in linhas:
            cur.execute(sql, {**linha, "ativo": ativo})
    return len(linhas)


def ler_gold(ativo: str) -> list[dict]:
    cols = ["data", "fechamento", "sma_20", "sma_50", "rsi_14", "bb_sup", "bb_inf"]
    with transacao() as cur:
        cur.execute(f"SELECT {', '.join(cols)} FROM gold_indicadores WHERE ativo = %s ORDER BY data", (ativo,))
        return [{c: (float(v) if c != "data" and v is not None else v) for c, v in zip(cols, linha)}
                for linha in cur.fetchall()]


# ── alertas (outbox) ─────────────────────────────────────────────────────────
def inserir_alertas(alertas: list[dict]) -> int:
    """Insere só os alertas ainda inexistentes (UNIQUE ativo+data+regra). Devolve quantos eram novos."""
    sql = """
        INSERT INTO alertas (ativo, data, regra, mensagem, valor)
        VALUES (%(ativo)s, %(data)s, %(regra)s, %(mensagem)s, %(valor)s)
        ON CONFLICT (ativo, data, regra) DO NOTHING
    """
    novos = 0
    with transacao() as cur:
        for a in alertas:
            cur.execute(sql, a)
            novos += cur.rowcount
    return novos


def alertas_pendentes() -> list[dict]:
    with transacao() as cur:
        cur.execute("SELECT id, mensagem FROM alertas WHERE enviado_em IS NULL ORDER BY id")
        return [{"id": i, "mensagem": m} for i, m in cur.fetchall()]


def marcar_enviado(alerta_id: int, canal: str) -> None:
    with transacao() as cur:
        cur.execute("UPDATE alertas SET enviado_em = now(), canal = %s WHERE id = %s", (canal, alerta_id))
