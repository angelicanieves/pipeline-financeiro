"""Regras de alerta (puras). Entrada: linhas diárias com indicadores, em ordem cronológica."""
from __future__ import annotations

from financeiro.config import Limites


def avaliar(ativo: str, linhas: list[dict], limites: Limites) -> list[dict]:
    """Avalia os últimos `limites.janela_dias` dias. Cada alerta é único por (ativo, data, regra)."""
    alertas: list[dict] = []
    n = len(linhas)
    for i in range(max(1, n - limites.janela_dias), n):
        atual, ant = linhas[i], linhas[i - 1]
        dia = atual["data"]

        def add(regra: str, mensagem: str, valor: float | None):
            alertas.append({"ativo": ativo, "data": dia, "regra": regra,
                            "mensagem": f"{ativo} {dia}: {mensagem}", "valor": valor})

        rsi = atual.get("rsi_14")
        if rsi is not None:
            if rsi >= limites.rsi_alto:
                add("RSI_SOBRECOMPRADO", f"RSI(14) em {rsi:.1f} (>= {limites.rsi_alto:g}): sobrecomprado", rsi)
            elif rsi <= limites.rsi_baixo:
                add("RSI_SOBREVENDIDO", f"RSI(14) em {rsi:.1f} (<= {limites.rsi_baixo:g}): sobrevendido", rsi)

        fech = atual["fechamento"]
        if atual.get("bb_sup") is not None and fech > atual["bb_sup"]:
            add("BOLLINGER_SUPERIOR", f"fechamento {fech:.2f} acima da banda superior {atual['bb_sup']:.2f}", fech)
        if atual.get("bb_inf") is not None and fech < atual["bb_inf"]:
            add("BOLLINGER_INFERIOR", f"fechamento {fech:.2f} abaixo da banda inferior {atual['bb_inf']:.2f}", fech)

        s20, s50, p20, p50 = atual.get("sma_20"), atual.get("sma_50"), ant.get("sma_20"), ant.get("sma_50")
        if None not in (s20, s50, p20, p50):
            if p20 <= p50 and s20 > s50:
                add("CRUZAMENTO_ALTA", "SMA(20) cruzou acima da SMA(50) (cruzamento de alta)", s20)
            elif p20 >= p50 and s20 < s50:
                add("CRUZAMENTO_BAIXA", "SMA(20) cruzou abaixo da SMA(50) (cruzamento de baixa)", s20)

        if ant["fechamento"] > 0:
            var = (fech / ant["fechamento"] - 1) * 100
            if abs(var) >= limites.variacao_pct:
                add("VARIACAO_FORTE", f"variação diária de {var:+.1f}% (limite {limites.variacao_pct:g}%)", var)
    return alertas
