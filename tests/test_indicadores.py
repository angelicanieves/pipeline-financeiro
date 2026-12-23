import math

from financeiro.indicadores import bollinger, calcular_todos, ema, rsi, sma

# Série clássica do RSI de Wilder (StockCharts), na precisão original dos preços.
WILDER = [44.3389, 44.0902, 44.1497, 43.6124, 44.3278, 44.8264, 45.0955, 45.4245, 45.8433, 46.0826,
          45.8931, 46.0328, 45.6140, 46.2820, 46.2820, 46.0028, 46.0328, 46.4116, 46.2222, 45.6439,
          46.2122, 46.2521, 45.7137, 46.4515, 45.7835, 45.3548, 44.0288, 44.1783, 44.2181, 44.5672,
          43.4205, 42.6628, 43.1314]
RSI_PUBLICADO = [70.53, 66.32, 66.55, 69.41, 66.36, 57.97]     # RSI(14) a partir do 15º preço


def test_sma():
    assert sma([1, 2, 3, 4, 5], 3) == [None, None, 2.0, 3.0, 4.0]


def test_ema_semente_e_recursao():
    r = ema([1, 2, 3, 4, 5], 3)          # k = 0,5 ; semente = SMA(1,2,3) = 2
    assert r[:2] == [None, None]
    assert r[2] == 2.0 and r[3] == 3.0 and r[4] == 4.0


def test_rsi_bate_com_o_exemplo_de_wilder():
    r = rsi(WILDER, 14)
    assert r[13] is None
    for obtido, esperado in zip(r[14:20], RSI_PUBLICADO):
        assert math.isclose(obtido, esperado, abs_tol=0.01)


def test_rsi_extremos():
    assert rsi(list(range(1, 30)), 14)[-1] == 100.0               # só subidas
    assert rsi(list(range(30, 1, -1)), 14)[-1] == 0.0             # só quedas
    assert rsi([5.0] * 30, 14)[-1] == 50.0                        # série constante


def test_bollinger_desvio_populacional():
    media, sup, inf = bollinger([1, 2, 3, 4, 5], n=5, k=2.0)
    assert media[4] == 3.0
    dp = math.sqrt(2.0)                                           # var populacional = 2
    assert math.isclose(sup[4], 3 + 2 * dp) and math.isclose(inf[4], 3 - 2 * dp)
    assert media[3] is None


def test_calcular_todos_tamanho_e_preenchimento():
    out = calcular_todos([float(x) for x in range(1, 61)])
    assert len(out) == 60
    assert out[0]["sma_20"] is None and out[19]["sma_20"] is not None
    assert out[48]["sma_50"] is None and out[49]["sma_50"] is not None
    assert out[13]["rsi_14"] is None and out[14]["rsi_14"] is not None
