"""Callbacks de ciclo de vida das tasks (viram alerta operacional)."""
from __future__ import annotations

import logging

from financeiro.notificacao import enviar_texto

log = logging.getLogger(__name__)


def _descricao(context: dict) -> str:
    ti = context["task_instance"]
    mapa = f"[{ti.map_index}]" if getattr(ti, "map_index", -1) >= 0 else ""
    return f"dag={ti.dag_id} task={ti.task_id}{mapa} run={context['run_id']} tentativa={ti.try_number}"


def _tentar_enviar(texto: str) -> None:
    try:
        enviar_texto(texto)
    except Exception:  # noqa: BLE001 - o callback nunca pode derrubar a task
        log.error("Não foi possível enviar o alerta operacional pelo webhook")


def alerta_falha(context: dict) -> None:
    """Falha definitiva (esgotou os retries ou erro não retentável)."""
    _tentar_enviar(f"FALHA no pipeline financeiro. {_descricao(context)} erro={type(context.get('exception')).__name__}")


def alerta_retry(context: dict) -> None:
    """Nova tentativa agendada."""
    log.warning("Nova tentativa agendada: %s erro=%s", _descricao(context), type(context.get("exception")).__name__)
