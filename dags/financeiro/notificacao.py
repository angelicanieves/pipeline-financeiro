"""Envio de alertas. Webhook opcional (ALERT_WEBHOOK_URL); sem ele, o alerta é apenas registrado no log.

A URL do webhook é um segredo: nunca entra em mensagens de erro nem em logs.
"""
from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)


class ErroNotificacao(Exception):
    """Falha no envio (mensagem sem URL)."""


def canal_ativo() -> str:
    return "webhook" if os.environ.get("ALERT_WEBHOOK_URL", "").strip() else "log"


def enviar_texto(texto: str) -> str:
    """Envia o texto e devolve o canal usado ('webhook' ou 'log')."""
    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        log.warning("[ALERTA simulado] %s", texto)
        return "log"

    import requests

    erro = None
    try:
        resposta = requests.post(url, json={"text": texto, "content": texto}, timeout=10)
        if resposta.status_code >= 400:
            erro = f"webhook respondeu HTTP {resposta.status_code}"
    except requests.RequestException as exc:
        erro = f"falha de rede no webhook ({type(exc).__name__})"
    if erro:
        raise ErroNotificacao(erro)        # fora do except: nada de URL encadeada
    return "webhook"
