# Pipeline financeiro de criptoativos — Apache Airflow

Projeto final de **Orquestração de Workflows**. Um pipeline diário que coleta as velas (candles) de
criptoativos da Binance, organiza os dados em camadas **bronze → silver → gold**, calcula indicadores
técnicos (médias móveis, RSI, Bandas de Bollinger) e dispara **alertas** quando as condições configuradas
são atingidas. Tudo roda em Docker: `docker compose up -d`.

> **Vídeo de apresentação (pitch):** `[COLE AQUI O LINK DO VÍDEO]`
> **Acesso ao vídeo:** `[ex.: YouTube "não listado" — qualquer pessoa com o link assiste, sem login]`

---

## 1. Problema e contexto

Uma mesa de análise quer acompanhar diariamente um conjunto de criptoativos e ser avisada quando algum
deles entra em condição relevante (sobrecompra/sobrevenda, rompimento de banda, cruzamento de médias,
variação brusca). Feito "na mão" ou em um script solto, isso quebra de formas conhecidas:

| Risco | Consequência |
|---|---|
| A API oscila ou bloqueia a região | O script falha e ninguém é avisado |
| Um ativo tem problema | Todos os outros ficam sem atualização |
| O script é executado de novo | Candles e alertas duplicados |
| Dado corrompido ou com lacuna | Indicador errado, alerta falso |
| A cada dia se rebaixa todo o histórico | Lento e desperdiça a API |

O pipeline resolve cada um desses pontos com orquestração (agendamento, retry, isolamento de falhas),
gravações idempotentes, portão de qualidade e carga incremental.

## 2. Arquitetura

```mermaid
flowchart LR
  SCH[Schedule<br/>21:10 America/Sao_Paulo<br/>= 00:10 UTC] --> LA[listar_ativos]
  LA --> G
  subgraph G["processar_ativo (1 grupo por ativo, em paralelo)"]
    direction LR
    B[buscar_candles<br/><b>BRONZE</b><br/>incremental + fallback] --> S[promover_silver<br/><b>SILVER</b><br/>tipagem + qualidade]
    S --> GO[calcular_indicadores<br/><b>GOLD</b><br/>SMA EMA RSI Bollinger]
    GO --> D[detectar_alertas<br/>caixa de saída]
  end
  G --> N[notificar_alertas<br/>trigger: all_done]
  API1[(api.binance.com)] -. primário .-> B
  API2[(data-api.binance.vision)] -. fallback .-> B
  B & S & GO & D --> PG[(PostgreSQL<br/>financeiro)]
  N --> WH[Webhook opcional<br/>Slack/Discord] 
  N --> PG
```

**Camadas**

| Camada | Tabela | O que guarda | Garantia |
|---|---|---|---|
| Bronze | `bronze_candles` | O array original da Binance (JSONB), host de origem e `run_id` | PK `(ativo, data)` + UPSERT |
| Silver | `silver_candles` | Candle tipado (`NUMERIC`), série validada e sem lacunas | Portão de qualidade + `CHECK` no banco |
| Gold | `gold_indicadores` | SMA 20/50, EMA 12/26, RSI 14, Bollinger 20/2 por dia | PK `(ativo, data)` + UPSERT |
| Alertas | `alertas` | Alertas gerados e se já foram enviados (outbox) | `UNIQUE (ativo, data, regra)` |

**Fluxo da DAG `pipeline_financeiro_cripto`:** `listar_ativos` devolve a lista de ativos; um *mapped task
group* cria uma cópia do grupo `processar_ativo` por ativo (bronze → silver → gold → alertas); no fim,
`notificar_alertas` envia o que estiver pendente.

## 3. Ferramentas e justificativas

| Ferramenta | Por que |
|---|---|
| **Apache Airflow 2.9 (LocalExecutor)** | O pipeline é **periódico** (1 vez ao dia, com horário certo), com dependências claras entre etapas e necessidade de histórico de execuções. O Airflow oferece agendamento, retry com backoff, callbacks, *dynamic task mapping* e uma UI (Grid/Graph/Logs) para acompanhar tudo. O LocalExecutor basta para 5 ativos e deixa o ambiente leve. |
| **PostgreSQL 16** | Transações, `ON CONFLICT` (UPSERT), `JSONB` para o dado cru, `CHECK` e visões. Um banco só atende as três camadas. |
| **Python puro nos indicadores** | Sem pandas/numpy: poucas dependências, código curto e testável, validado contra um exemplo publicado (RSI de Wilder). |
| **Binance API pública (klines)** | Sem chave, sem cadastro, 1.000 velas por chamada, com host alternativo de dados de mercado. |
| **Docker Compose** | Sobe Airflow + bancos com um comando, igual em qualquer máquina. |

## 4. Como executar do zero

Pré-requisitos: Docker Desktop em execução e acesso à internet.

```bash
git clone <URL-DO-REPOSITORIO>
cd pipeline-financeiro-cripto
docker compose up -d
docker compose ps        # espere o webserver e o scheduler ficarem (healthy): ~3 a 5 min na 1ª vez
```

1. Abra **http://localhost:8080** (usuário `admin`, senha `admin`).
2. Na lista de DAGs, abra **`pipeline_financeiro_cripto`** (ela já nasce ativa) e clique em **▶ Trigger DAG**.
3. Acompanhe no **Grid** / **Graph**: cinco grupos `processar_ativo` rodando em paralelo e, no fim, `notificar_alertas`.
4. Veja os dados:
   ```bash
   docker exec -it fin-analitico-db psql -U financeiro -d financeiro
   ```
   ```sql
   SELECT * FROM v_ultimos_indicadores;
   SELECT * FROM v_alertas_recentes LIMIT 20;
   ```

A primeira execução faz o *backfill* (400 dias). As seguintes buscam só o que é novo.

Para recomeçar do zero: `docker compose down -v && docker compose up -d`.
Testes unitários (sem Docker): `pip install pytest requests && python -m pytest tests -q`.

### Parâmetros (variáveis de ambiente, todos opcionais)

| Variável | Padrão | Efeito |
|---|---|---|
| `ATIVOS` | `BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT` | Ativos monitorados (também pela Variable `ativos` do Airflow) |
| `DIAS_BACKFILL` | `400` | Histórico buscado na primeira execução |
| `RSI_ALTO` / `RSI_BAIXO` | `70` / `30` | Limiares de sobrecompra e sobrevenda |
| `VARIACAO_ALERTA_PCT` | `8` | Variação diária (%) considerada forte |
| `ALERTA_JANELA_DIAS` | `3` | Quantos dias recentes são avaliados a cada execução |
| `ALERT_WEBHOOK_URL` | vazio | Webhook Slack/Discord. Vazio = alertas só no log. Guarde no `.env` (fora do Git) |
| `BINANCE_HOSTS` | vazio | Só para simular queda da API (veja a seção 7) |

Para aplicar um valor: `ALERTA_JANELA_DIAS=30 docker compose up -d` (Linux/Mac) ou, no PowerShell,
`$env:ALERTA_JANELA_DIAS=30; docker compose up -d`.

## 5. Requisitos mínimos do projeto

| Requisito | Como é atendido | Onde |
|---|---|---|
| **Agendamento** | `schedule="10 21 * * *"`, `start_date` com `America/Sao_Paulo`, `catchup=False` | `dags/pipeline_financeiro_cripto.py` |
| **Resiliência** | Retry com backoff exponencial (4x) na API; host alternativo; erro definitivo (símbolo inválido, dado reprovado) não repete; `on_failure_callback` e `on_retry_callback` | `binance.py`, `callbacks.py`, DAG |
| **Idempotência** | UPSERT em bronze/silver/gold; alertas com `UNIQUE` (outbox); carga incremental por marca d'água | `repository.py`, `sql/init.sql` |
| **Modularidade** | Tasks pequenas e independentes; regras puras separadas do Airflow (`indicadores`, `qualidade`, `regras_alerta`) | `dags/financeiro/` |
| **Persistência** | PostgreSQL com bronze, silver, gold e alertas | `sql/init.sql` |
| **Observabilidade** | UI do Airflow (Grid, Graph, Logs), logs por ativo, tabela `alertas` e visões SQL | UI + `v_*` |

## 6. Decisões técnicas

- **Airflow e não Prefect.** O pipeline é *time-driven* (uma janela diária fixa) e se beneficia do Grid do
  Airflow para ver cada ativo em cada dia. O Prefect brilharia mais num fluxo *event-driven*, que não é o caso.
- **Um grupo por ativo (mapped task group).** Cada ativo percorre sua própria cadeia: se `SOLUSDT` falhar, os
  outros quatro terminam normalmente. O `notificar_alertas` usa `trigger_rule="all_done"` para enviar os
  alertas dos ativos que deram certo mesmo com falha parcial; o run continua marcado como *failed*, e a falha fica visível.
- **Carga incremental por marca d'água.** A última data gravada na bronze define o `startTime` da próxima chamada.
  Só entram velas **fechadas** (`closeTime` no passado): a vela do dia corrente ainda muda e geraria dado instável.
- **Idempotência em toda parte, com a chave certa em cada camada.** `(ativo, data)` nas três camadas; `(ativo, data,
  regra)` nos alertas. Reexecutar o dia (ou a DAG inteira) não duplica nada.
- **Silver e gold reprocessam a série inteira do ativo.** São poucas centenas de linhas por ativo, então o custo é
  desprezível e o resultado é determinístico (uma correção na bronze se propaga). O incremental fica onde importa:
  nas chamadas à API.
- **Portão de qualidade antes dos indicadores.** A série é reprovada (e a task falha, sem retry) se houver
  lacuna de datas, vela duplicada, preço não positivo ou OHLC incoerente. Um `CHECK` no banco é a segunda barreira.
  Indicador calculado sobre dado ruim gera alerta falso, que é pior que não gerar alerta.
- **Alertas com padrão *outbox*.** O alerta é gravado uma vez (`UNIQUE`) e depois enviado; `enviado_em` marca o que
  já saiu. Se o envio falhar, o alerta continua pendente e sai na próxima tentativa, sem mensagem duplicada. A
  garantia é *at-least-once* (se o envio acontecer e a gravação de `enviado_em` falhar, ele pode sair de novo).
- **Fallback de host.** `api.binance.com` pode estar bloqueado ou instável em algumas regiões; o host de dados de
  mercado (`data-api.binance.vision`) serve os mesmos klines. O código troca de host antes de gastar um retry.
- **Indicadores sem pandas.** SMA, EMA, RSI de Wilder e Bollinger (desvio populacional) em Python puro, com teste
  que reproduz os seis valores publicados do exemplo clássico do RSI.
- **Horário.** 21:10 em Brasília = 00:10 UTC, logo depois do fechamento da vela diária (00:00 UTC). O Brasil não
  tem mais horário de verão, então o horário não deriva ao longo do ano.
- **Segredos.** O webhook de alerta vem de variável de ambiente (`.env`, ignorado pelo Git), e mensagens de erro e
  logs nunca incluem a URL.

## 7. Roteiro de demonstração

**Idempotência.** Rode a DAG duas vezes e compare:
```sql
SELECT 'bronze' camada, COUNT(*) FROM bronze_candles
UNION ALL SELECT 'silver', COUNT(*) FROM silver_candles
UNION ALL SELECT 'gold', COUNT(*) FROM gold_indicadores
UNION ALL SELECT 'alertas', COUNT(*) FROM alertas;
```
As contagens da segunda execução são iguais (no mesmo dia), e a bronze só ganha linhas quando surge vela nova.

**Ver alertas na demonstração.** Com os limiares padrão pode não haver alerta no dia. Para forçar a análise de um
período maior: `ALERTA_JANELA_DIAS=30 docker compose up -d` e rode a DAG de novo.

**Falha isolada de um ativo.** Em *Admin → Variables*, crie `ativos` = `BTCUSDT,FAKEUSDT,ETHUSDT` e dispare a DAG:
o grupo de `FAKEUSDT` fica vermelho (símbolo inválido, sem retry) e os outros terminam verdes; o
`notificar_alertas` roda assim mesmo. Apague a Variable depois.

**Fallback e retry.** `BINANCE_HOSTS=https://invalido.local,https://data-api.binance.vision docker compose up -d`
faz o host principal falhar e a coleta usar o alternativo (veja `fonte` na bronze). Com
`BINANCE_HOSTS=https://invalido.local`, todos os hosts falham: a task `buscar_candles` fica *up_for_retry*, com
esperas crescentes. Volte ao normal com `BINANCE_HOSTS= docker compose up -d`.

## 8. Estrutura

```
.
├── docker-compose.yml
├── sql/init.sql                          # tabelas, constraints e visões
├── dags/
│   ├── pipeline_financeiro_cripto.py     # a DAG
│   └── financeiro/
│       ├── binance.py                    # API: incremental, fallback, só velas fechadas
│       ├── indicadores.py                # SMA, EMA, RSI, Bollinger (puro)
│       ├── qualidade.py                  # portão de qualidade da silver (puro)
│       ├── regras_alerta.py              # regras de alerta (puro)
│       ├── repository.py                 # PostgreSQL (UPSERT)
│       ├── notificacao.py · callbacks.py # alertas e callbacks de ciclo de vida
│       └── config.py
├── tests/                                # 25 testes unitários
└── README.md
```

## Limitações e próximos passos
- Uma fonte de dados (Binance). Uma segunda fonte permitiria *reconciliar* preços entre provedores.
- Um painel (Grafana/Streamlit) sobre as visões `v_*` seria o passo natural para consumo.
- Para dezenas de ativos ou frequência maior, trocar para CeleryExecutor/KubernetesExecutor.
