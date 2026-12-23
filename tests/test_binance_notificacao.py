from datetime import date

import pytest
import requests

from financeiro import binance, notificacao
from financeiro.binance import ErroAPI

DIA_MS = 86_400_000
T0 = 1_767_225_600_000                      # 2026-01-01 00:00 UTC


def kline(i, fechada=True):
    abre = T0 + i * DIA_MS
    return [abre, "100", "110", "90", "105", "12.5", abre + DIA_MS - 1, "0", 1, "0", "0", "0"]


def test_inicio_incremental_e_backfill():
    ini = binance.calcular_inicio_ms(date(2026, 1, 1), date(2026, 1, 10), 400)
    assert ini == T0 + DIA_MS                                     # dia seguinte ao último gravado
    ini = binance.calcular_inicio_ms(None, date(2026, 1, 10), 9)
    assert ini == T0                                              # hoje - 9 dias = 2026-01-01


def test_para_candle_e_data():
    c = binance.para_candle(kline(0))
    assert c["data"] == date(2026, 1, 1) and str(c["fechamento"]) == "105" and str(c["volume"]) == "12.5"


def test_so_velas_fechadas(monkeypatch):
    agora = T0 + 2 * DIA_MS + 1000                                # a vela do dia 3 ainda está aberta
    monkeypatch.setattr(binance, "buscar_klines",
                        lambda simbolo, inicio, hosts=None: ([kline(0), kline(1), kline(2)], "host-a"))
    velas, host = binance.coletar_velas_fechadas("BTCUSDT", T0, agora)
    assert [binance.data_da_vela(k) for k in velas] == [date(2026, 1, 1), date(2026, 1, 2)]
    assert host == "host-a"


def test_fallback_de_host(monkeypatch):
    chamadas = []

    def falso(host, caminho, params):
        chamadas.append(host)
        if host == "https://api.binance.com":
            raise ErroAPI("bloqueado", retentavel=True, trocar_host=True)
        return [kline(0)]

    monkeypatch.setattr(binance, "_get_json", falso)
    klines, host = binance.buscar_klines("BTCUSDT", T0)
    assert host == "https://data-api.binance.vision" and len(chamadas) == 2 and len(klines) == 1


def test_simbolo_invalido_nao_troca_host_nem_repete(monkeypatch):
    with pytest.raises(ErroAPI) as e:
        binance.buscar_klines("btc usdt!", T0)
    assert e.value.retentavel is False

    def http400(host, caminho, params):
        raise ErroAPI("HTTP 400", retentavel=False, trocar_host=False)

    monkeypatch.setattr(binance, "_get_json", http400)
    with pytest.raises(ErroAPI) as e:
        binance.buscar_klines("FAKEUSDT", T0)
    assert e.value.retentavel is False


def test_todos_os_hosts_falhando_levanta_erro_retentavel(monkeypatch):
    def cai(host, caminho, params):
        raise ErroAPI("fora do ar", retentavel=True, trocar_host=True)

    monkeypatch.setattr(binance, "_get_json", cai)
    with pytest.raises(ErroAPI) as e:
        binance.buscar_klines("BTCUSDT", T0)
    assert e.value.retentavel is True


def test_notificacao_sem_webhook_usa_log(monkeypatch):
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert notificacao.enviar_texto("teste") == "log"


def test_notificacao_erro_nao_vaza_url(monkeypatch):
    segredo = "https://hooks.exemplo.com/services/SEGREDO-123"
    monkeypatch.setenv("ALERT_WEBHOOK_URL", segredo)

    def explode(*a, **k):
        raise requests.ConnectionError(f"falha em {segredo}")

    monkeypatch.setattr(requests, "post", explode)
    with pytest.raises(notificacao.ErroNotificacao) as e:
        notificacao.enviar_texto("x")
    assert "SEGREDO" not in str(e.value) and e.value.__context__ is None


def test_hosts_configuraveis_por_ambiente(monkeypatch):
    from financeiro import config
    monkeypatch.delenv("BINANCE_HOSTS", raising=False)
    assert config.hosts_binance() == config.HOSTS_BINANCE
    monkeypatch.setenv("BINANCE_HOSTS", "https://invalido.local/, https://data-api.binance.vision")
    assert config.hosts_binance() == ("https://invalido.local", "https://data-api.binance.vision")
