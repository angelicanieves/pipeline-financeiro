"""
Pipeline financeiro de criptoativos (Airflow) — arquitetura medalhão
====================================================================
Todo dia às 21:10 (America/Sao_Paulo) = 00:10 UTC, logo após o fechamento da vela diária da Binance.
Um "mapped task group" por ativo: cada ativo segue seu próprio caminho, e a falha de um NÃO derruba os outros.

  listar_ativos
        |
        +--> [processar_ativo  x N ativos]                       (fan-out dinâmico)
        |      buscar_candles   (BRONZE: incremental, só velas fechadas, host alternativo)
        |        -> promover_silver      (SILVER: tipagem + portão de qualidade)
        |          -> calcular_indicadores  (GOLD: SMA, EMA, RSI, Bollinger)
        |            -> detectar_alertas    (grava na caixa de saída, sem duplicar)
        v
  notificar_alertas  (fan-in, roda mesmo com falhas parciais; envia só o que ainda está pendente)
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timedelta, timezone

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowFailException
from airflow.models import Variable

from financeiro import binance, config, indicadores, qualidade, regras_alerta, repository
from financeiro.callbacks import alerta_falha, alerta_retry
from financeiro.notificacao import ErroNotificacao, enviar_texto

log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": alerta_falha,       # alerta em QUALQUER task que falhar de vez
}


@task(task_id="listar_ativos")
def listar_ativos() -> list[str]:
    """Lista de ativos: Variable `ativos` do Airflow (se existir) ou variável de ambiente ATIVOS."""
    bruto = Variable.get("ativos", default_var=None) or os.environ.get("ATIVOS", config.ATIVOS_PADRAO)
    ativos = config.parse_ativos(bruto)
    if not ativos:
        raise AirflowFailException("Nenhum ativo configurado")
    log.info("Ativos: %s", ativos)
    return ativos


# ── BRONZE ───────────────────────────────────────────────────────────────────
@task(
    task_id="buscar_candles",
    retries=4,
    retry_delay=timedelta(seconds=30),
    retry_exponential_backoff=True,            # 30s, 1min, 2min, 4min ...
    max_retry_delay=timedelta(minutes=10),
    on_failure_callback=alerta_falha,
    on_retry_callback=alerta_retry,
)
def buscar_candles(ativo: str, run_id=None) -> dict:
    """Incremental: só busca velas depois da última gravada (1ª execução: backfill)."""
    agora_ms = int(time.time() * 1000)
    ultima = repository.ultima_data_bronze(ativo)
    inicio_ms = binance.calcular_inicio_ms(ultima, datetime.now(timezone.utc).date(), config.dias_backfill())

    erro_definitivo = None
    try:
        velas, host = binance.coletar_velas_fechadas(ativo, inicio_ms, agora_ms)
    except binance.ErroAPI as erro:
        if erro.retentavel:
            raise                               # deixa o Airflow repetir com backoff
        erro_definitivo = f"{ativo}: {erro}"
    if erro_definitivo:
        raise AirflowFailException(erro_definitivo)   # ex.: símbolo inválido não adianta repetir

    novas = repository.upsert_bronze(ativo, velas, host, run_id, binance.data_da_vela) if velas else 0
    log.info("%s: %d vela(s) nova(s) (última já gravada: %s; fonte: %s)", ativo, novas, ultima, host)
    return {"ativo": ativo, "novas": novas, "fonte": host}


# ── SILVER ───────────────────────────────────────────────────────────────────
@task(task_id="promover_silver", retries=2, retry_delay=timedelta(seconds=20))
def promover_silver(ativo: str, _bronze: dict) -> dict:
    """Tipa e valida a série inteira do ativo; reprovou na qualidade = task falha (não repete)."""
    candles = [binance.para_candle(k) for k in repository.ler_bronze(ativo)]
    motivo = None
    try:
        qualidade.validar_serie(candles)
    except qualidade.ErroQualidade as erro:
        motivo = str(erro)
    if motivo:
        raise AirflowFailException(f"{ativo}: dados reprovados na qualidade ({motivo})")
    linhas = repository.upsert_silver(ativo, candles)
    return {"ativo": ativo, "linhas": linhas, "ultima_data": candles[-1]["data"].isoformat()}


# ── GOLD ─────────────────────────────────────────────────────────────────────
@task(task_id="calcular_indicadores", retries=2, retry_delay=timedelta(seconds=20))
def calcular_indicadores(ativo: str, _silver: dict) -> dict:
    """Recalcula os indicadores sobre todo o histórico (determinístico: UPSERT, sem duplicar)."""
    serie = repository.ler_silver(ativo)
    ind = indicadores.calcular_todos([s["fechamento"] for s in serie])
    linhas = [{"data": s["data"], "fechamento": s["fechamento"], **i} for s, i in zip(serie, ind)]
    return {"ativo": ativo, "linhas": repository.upsert_gold(ativo, linhas)}


@task(task_id="detectar_alertas", retries=2, retry_delay=timedelta(seconds=20))
def detectar_alertas(ativo: str, _gold: dict) -> dict:
    """Aplica as regras aos dias recentes e grava na caixa de saída (UNIQUE evita repetição)."""
    alertas = regras_alerta.avaliar(ativo, repository.ler_gold(ativo), config.limites_do_ambiente())
    novos = repository.inserir_alertas(alertas)
    log.info("%s: %d condição(ões) detectada(s), %d alerta(s) novo(s)", ativo, len(alertas), novos)
    return {"ativo": ativo, "detectados": len(alertas), "novos": novos}


@task_group(group_id="processar_ativo")
def processar_ativo(ativo):
    bronze = buscar_candles(ativo)
    silver = promover_silver(ativo, bronze)
    gold = calcular_indicadores(ativo, silver)
    detectar_alertas(ativo, gold)


# ── FAN-IN: notificação ──────────────────────────────────────────────────────
@task(task_id="notificar_alertas", trigger_rule="all_done", retries=2, retry_delay=timedelta(seconds=30))
def notificar_alertas() -> dict:
    """Envia o que está pendente. Falhou o envio? O alerta continua pendente e sai na próxima tentativa."""
    pendentes = repository.alertas_pendentes()
    enviados, falhas = 0, 0
    for alerta in pendentes:
        erro = None
        try:
            canal = enviar_texto(alerta["mensagem"])
        except ErroNotificacao as e:
            erro = str(e)
        if erro:
            falhas += 1
            log.error("Alerta %s não enviado: %s", alerta["id"], erro)
            continue
        repository.marcar_enviado(alerta["id"], canal)
        enviados += 1
    log.info("Alertas: %d enviado(s), %d falha(s)", enviados, falhas)
    if falhas:
        raise RuntimeError(f"{falhas} alerta(s) não enviado(s); permanecem pendentes")
    return {"enviados": enviados}


@dag(
    dag_id="pipeline_financeiro_cripto",
    description="Velas diárias (Binance) -> bronze/silver/gold -> indicadores técnicos -> alertas",
    schedule="10 21 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz=config.TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["financeiro", "medalhao", "projeto-final"],
    doc_md=__doc__,
)
def pipeline_financeiro_cripto():
    ativos = listar_ativos()
    processados = processar_ativo.expand(ativo=ativos)
    processados >> notificar_alertas()


pipeline_financeiro_cripto()
