from datetime import date, timedelta
from decimal import Decimal as D

import pytest

from financeiro.config import Limites
from financeiro.qualidade import ErroQualidade, validar_serie
from financeiro.regras_alerta import avaliar

LIM = Limites(rsi_alto=70, rsi_baixo=30, variacao_pct=8, janela_dias=1)


def vela(dia, o=100, h=110, l=90, c=105, v=10):
    return {"data": dia, "abertura": D(o), "maxima": D(h), "minima": D(l), "fechamento": D(c), "volume": D(v)}


def serie(n=5, inicio=date(2026, 1, 1)):
    return [vela(inicio + timedelta(days=i)) for i in range(n)]


def test_serie_valida_passa():
    validar_serie(serie())


def test_lacuna_de_datas_reprova():
    s = serie()
    del s[2]
    with pytest.raises(ErroQualidade, match="lacuna"):
        validar_serie(s)


def test_duplicada_e_fora_de_ordem_reprovam():
    s = serie()
    s[3] = dict(s[2])
    with pytest.raises(ErroQualidade, match="duplicada"):
        validar_serie(s)


def test_ohlc_incoerente_e_preco_invalido_reprovam():
    s = serie()
    s[1]["maxima"] = D(80)                      # máxima abaixo da abertura/fechamento
    with pytest.raises(ErroQualidade, match="OHLC"):
        validar_serie(s)
    s = serie()
    s[0]["fechamento"] = D(0)
    with pytest.raises(ErroQualidade, match="não positivo"):
        validar_serie(s)


def test_serie_vazia_reprova():
    with pytest.raises(ErroQualidade):
        validar_serie([])


def linha(dia, fech=100.0, **kw):
    base = {"data": dia, "fechamento": fech, "sma_20": None, "sma_50": None,
            "rsi_14": None, "bb_sup": None, "bb_inf": None}
    base.update(kw)
    return base


D1, D2 = date(2026, 1, 1), date(2026, 1, 2)


def regras(linhas):
    return {a["regra"] for a in avaliar("BTCUSDT", linhas, LIM)}


def test_rsi_sobrecomprado_e_sobrevendido():
    assert "RSI_SOBRECOMPRADO" in regras([linha(D1), linha(D2, rsi_14=70.0)])      # no limite conta
    assert "RSI_SOBREVENDIDO" in regras([linha(D1), linha(D2, rsi_14=30.0)])
    assert regras([linha(D1), linha(D2, rsi_14=50.0)]) == set()


def test_bollinger():
    assert "BOLLINGER_SUPERIOR" in regras([linha(D1), linha(D2, fech=120, bb_sup=110.0, bb_inf=90.0)])
    assert "BOLLINGER_INFERIOR" in regras([linha(D1), linha(D2, fech=80, bb_sup=110.0, bb_inf=90.0)])


def test_cruzamento_de_medias():
    alta = regras([linha(D1, sma_20=9.0, sma_50=10.0), linha(D2, sma_20=11.0, sma_50=10.0)])
    baixa = regras([linha(D1, sma_20=11.0, sma_50=10.0), linha(D2, sma_20=9.0, sma_50=10.0)])
    assert "CRUZAMENTO_ALTA" in alta and "CRUZAMENTO_BAIXA" in baixa
    assert regras([linha(D1, sma_20=11.0, sma_50=10.0), linha(D2, sma_20=12.0, sma_50=10.0)]) == set()


def test_variacao_forte():
    assert "VARIACAO_FORTE" in regras([linha(D1, fech=100.0), linha(D2, fech=108.0)])     # +8% no limite
    assert "VARIACAO_FORTE" in regras([linha(D1, fech=100.0), linha(D2, fech=90.0)])      # -10%
    assert regras([linha(D1, fech=100.0), linha(D2, fech=107.9)]) == set()


def test_so_avalia_a_janela_recente():
    antigo_alerta = linha(D1, rsi_14=90.0)                      # fora da janela de 1 dia
    assert regras([linha(date(2025, 12, 31)), antigo_alerta, linha(D2, rsi_14=50.0)]) == set()
