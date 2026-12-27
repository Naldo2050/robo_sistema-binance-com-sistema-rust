# Backlog Consolidado da Auditoria (E01–E13)

> **Referência auditada:** `F:\robo_e02_baseline` (commit `28ae5f5d6d82cf87338b707dc08d134dad02e99b` — cópia preservada)
> **Histórico preservado:** `docs/CONTROLE_ETAPAS.md` (entradas históricas mantidas; `E13` = `APROVADA COM LIMITAÇÕES`)
> **Roteiro vinculado:** `docs/ROTEIRO_IMPLANTACAO.md` (`E14–E34` permanecem `PENDENTES`; a aprovação da `E13` não autoriza `E14` nem qualquer implementação)

## Declarações obrigatórias de limitação e governança

- **`E13` = `APROVADA COM LIMITAÇÕES`.** O **item 16** da conferência das 68 pendências (`consumidores de prob_up: respeito ao ml_stale nao verificado`) permanece **parcialmente coberto e aberto**; não presumir inatividade global do módulo `D16` (`semantic_payload_builder_v3.py`) nem execução reproduzida com `HYBRID_ENABLED=True` (`D04`).
- **Registro ≠ correção ou validação:** todos os demais achados (`D01–D19`, `R01–R11`, `NV01–NV12`) mantêm seus status individuais.
- **Rollback para REST não autoriza decisão com book inseguro.**
- **O `.pyd` instalado no `.venv` está `POSSIVELMENTE DEFASADO`, não comprovadamente divergente** (wheel `wheels_fix_20261211`, v`0.1.1`, SHA-256 `d83e19aaccdda7c1121344a19c452ed7830a4593c27b7f68971761e98718b78f`, sem SHA de commit embutido; houve commit `35df244` em `2026-12-23` em `rust/src/`).
- **A varredura limitada de segredos da E11 (8 regex em linhas adicionadas dos 17 commits locais) não prova ausência de segredos.**
- **Ausência de itens `P0` NÃO garante segurança:** permanecem vigentes todos os bloqueios a treino/promoção de ML, coleta para pesquisa e operação real até o atendimento integral dos gates correspondentes.
- **A causa da falha de toolchain Rust (`dlltool.exe: CreateProcess`, `NV01`) NÃO é apresentada como provada** (a hipótese de ausência de utilitários MinGW auxiliares permanece hipótese).
- **Nenhum `push` ocorre sem revisão de segredos, confirmação do repositório correto (`rust`) e autorização explícita do usuário.**
- **`E14–E34` permanecem `PENDENTES`; nenhuma implementação está autorizada.**

---

## 1. Itens `D01–D18`

| ID | Descrição | Origem | Evidência disponível | Classificação rigorosa | Prioridade proposta | Dependências entre IDs | Teste existente / proposto | Etapa(s) e fechamento final | Status |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- | :--- | :--- | :---: |
| **D01** | `_worker` de refresh em background do orderbook sobrescreve cache, horário, zera falhas e bate heartbeat sem validar `exchange_ms`/idade | E01d, E05 | `market_orchestrator/orderbook/orderbook_wrapper.py:_worker:647-662` *(impacto em execução real não reproduzido nesta auditoria)* | Comportamento demonstrado no código | **P1** *(integridade de dado de decisão)* | não identificada | *Proposto:* `test_orderbook_worker_cache.py` (ref. `3eefd7a`) | **E15** (fechamento final) | `ABERTO` |
| **D02** | Ausência de rejeição de offset negativo excessivo na coleta de orderbook no fechamento da janela | E01d, E05 | `config/settings.py`, `market_orchestrator/orderbook/orderbook_wrapper.py` (0 ocorrências de `NEGATIVE_OFFSET`) | Comportamento demonstrado no código | **P1** *(integridade temporal do book)* | **a confirmar** (`57fccfc` antecede `3eefd7a` no git) | *Proposto:* `test_orderbook_request_at_close.py` (ref. `57fccfc`) | **E15** (fechamento final) | `ABERTO` |
| **D03** | CVD, baleias e setores em `_create_snapshot` retornam totais corridos sem cortar trades com `T >= close_ms` | E01d, E09 | `flow_analyzer/core.py:640-664, 1043-1067`; `market_orchestrator.py:1371,1377`; `window_processor.py:1039` *(cenário de impacto/vazamento em runtime **não foi reproduzido**)* | Comportamento demonstrado no código *(impacto hipotético)* | **P1** *(risco de contaminação pós-fechamento)* | não identificada | *Proposto:* `test_cvd_cut_at_close.py`, `test_whale_sector_cut_at_close.py` (ref. `30d5d99`) | **E16** (implementar corte e testes — fechamento primário) → **E22** (consolidar na matriz versionada) | `ABERTO` |
| **D04** | Com `HYBRID_ENABLED=True`, `MLInferenceEngine.predict()` executa modelo Spot (`valid_for_futures=False`) e retorna `status='ok'`; `predict_up_probability()` ignora `ml_stale` e `window_processor.py` não propaga elegibilidade ao `quant_model` | E03, E04, E10, E11 | `ml/inference_engine.py:predict:506-660`; `ml/model_inference.py:48-51`; `window_processor.py:1299-1309` *(comportamento com `HYBRID_ENABLED=True` **não foi reproduzido**; default é `False`)* | Risco condicional *(não reproduzido com flag ligada)* | **P1** *(bloqueador de ML/híbrido)* | não identificada | *Proposto:* teste com `HYBRID_ENABLED=True` + modelo `valid_for_futures=False` | **E16** (trava fail-closed no motor) → **E28** (contrato definitivo e fechamento final) | `ABERTO` |
| **D05** | Pré-processamento em `ml/train_model.py` (seleção de nulos, remoção de correlacionadas, `fillna(X.median())`) ocorre antes do split | E08, E10 | `ml/train_model.py:prepare_features_targets:413-430` *(impacto quantitativo não medido)* | Comportamento demonstrado no código | **P1** *(bloqueador de treino ML)* | não identificada | *Proposto:* teste anti-leakage pré-split | **E26** (fechamento final) | `ABERTO` |
| **D06** | `TimeSeriesSplit` em `ml/train_model.py` sem `gap`/purge/embargo com `lookahead_windows=15` | E08, E10 | `ml/train_model.py:608,616` | Comportamento demonstrado no código | **P1** *(bloqueador de treino ML)* | a confirmar (`D05` no mesmo pipeline) | *Proposto:* teste garantindo separação ≥ `lookahead` | **E26** (fechamento final) | `ABERTO` |
| **D07** | `shift(-lookahead)` em `ml/train_model.py` não agrupa por `segment_id` | E08, E10 | `ml/train_model.py:383` | Comportamento demonstrado no código | **P1** *(bloqueador de treino ML)* | não identificada | *Proposto:* teste com múltiplos `segment_id` | **E23** (regras de rótulo/segmento) → **E26** (aplicação no treino e fechamento final) | `ABERTO` |
| **D08** | `FeatureStore._flush()` retém partições já gravadas se outra data falhar no mesmo lote; escrita direta sem troca atômica (`.tmp` + `rename`); sem `threading.Lock` | E07 | `data_processing/feature_store.py:_flush:258-305` *(cenário de falha parcial multi-data e arquivo parcial **não foram reproduzidos**)* | Comportamento demonstrado no código *(impacto hipotético)* | **P2** *(integridade de persistência)* | não identificada | *Proposto:* testes de falha parcial multi-data, escrita atômica e concorrência | **E17** (fechamento final) | `ABERTO` |
| **D09** | `OutcomeTracker.register_signal` assume `CLEAN` e `decision_eligible=1` se `continuity` for omitido | E08 | `trading/outcome_tracker.py:register_signal:148-156` | Comportamento demonstrado no código | **P2** *(contaminação de outcomes)* | não identificada | *Proposto:* teste esperando fail-closed sem `continuity` | **E16** (bloqueio fail-closed imediato) → **E23** (revisão de outcomes e fechamento final) | `ABERTO` |
| **D10** | `_get_fallback_metrics` retorna `0.0` em erro para `cvd`, `whale_delta`, `flow_imbalance` | E09 | `flow_analyzer/core.py:_get_fallback_metrics:1282-1290` | Comportamento demonstrado no código | **P2** *(viola fail-closed)* | não identificada | *Proposto:* teste forçando erro e validando ausência/`None` | **E16** (fechamento final) | `ABERTO` |
| **D11** | Regra de borda da janela no `HEAD` usa `anchor_ts` sem teto de `2000 ms` no início e sem prova de silêncio no fim (difere de `e0fad79`) | E01d, E06, E09 | `flow_analyzer/core.py:_get_flow_window_integrity:1216-1245` *(**divergência não prova defeito**; não avaliada em dados reais)* | Divergência de implementação | **P2** *(consistência temporal)* | a confirmar (`D03` no mesmo arquivo) | *Proposto:* `test_flow_window_integrity_edges.py` (ref. `e0fad79`) | **E16** (decisão de regra e fechamento final) | `ABERTO` |
| **D12** | Ausência de `feature_quality` (`_warmup_meta`) nos Parquets gravados por `window_processor.py` | E01d, E07 | `market_orchestrator/windows/window_processor.py:1414-1439`; 12 Parquets em `features/` | Divergência de implementação *(vs. `20d2db3`)* | **P2** *(rastreabilidade ML)* | `D08` (persistência segura no Parquet) | *Proposto:* `test_feature_quality_columns.py` (ref. `20d2db3`) | **E24** (fechamento final) | `ABERTO` |
| **D13** | Ausência de `market_type`, `exchange` e `source_stream` nos eventos, `signal_outcomes`, `events` e Parquets; `15/18` outcomes com `window_uid=NULL` | E04, E07, E08 | `data_processing/`, `events/`, `dados/trading_bot.db` (`mode=ro`), `features/*.parquet` | Comportamento demonstrado no código e dados | **P2** *(rastreabilidade Spot×Futures)* | não identificada | *Proposto:* testes de contrato de proveniência | **E14** (contrato nos eventos/registros) → **E20** (gravação bruta) → **E24** (dataset versionado e fechamento final) | `ABERTO` |
| **D14** | Critério `_ml_usable` diverge (`>=5` em `feature_calculator.py:44,202` vs `>=7 ou hist>=15` em `inference_engine.py:604-607`) e docstrings desatualizadas (`>=7`, `RSI 95.0`) | E10 | `ml/feature_calculator.py:11-12,44,182,202`; `ml/inference_engine.py:604-607` | Divergência de implementação | **P2** *(consistência ML)* | não identificada | *Proposto:* teste de paridade de `_ml_usable` | **E16** (alinhamento fail-closed) → **E22** (docstrings/matriz) → **E28** (contrato de inferência e fechamento final) | `ABERTO` |
| **D15** | `clock_sync.py` (Spot `api.binance.com/api/v3/time`) usado em `flow_analyzer/core.py` e `events/event_saver.py` enquanto `time_manager.py` usa Futures (`fapi/v1/time`) | E04, E06 | `monitoring/clock_sync.py:25`; `monitoring/time_manager.py:108`; `flow_analyzer/core.py:87,432` *(efeito prático da diferença entre os dois relógios **não foi demonstrado**)* | Comportamento demonstrado no código *(efeito não demonstrado)* | **P2** *(mistura de relógios)* | não identificada | *Proposto:* teste garantindo fonte única Futures | **E14** (isolamento Futures) → **E16** (remoção de dependência Spot e fechamento final) | `ABERTO` |
| **D16** | `semantic_payload_builder_v3.py:625` assume `ml_stale=False` por padrão (fail-open); não foram encontrados imports em produção nas buscas realizadas | E10 | `market_orchestrator/ai/semantic_payload_builder_v3.py:625` *(ausência de imports encontrados **não prova inatividade global**, p. ex. import dinâmico)* | Risco condicional | **P3** *(risco latente)* | não identificada | *Proposto:* busca dinâmica + correção fail-closed ou remoção | **E16** (correção fail-closed) → **E29** (revisão da camada LLM e fechamento final) | `ABERTO` |
| **D17** | `ruff check . --no-cache --statistics` reporta `2917` violações históricas | E02, E12 | Saída E02 (`EXIT_CODE=1`, `ruff 0.17.4`) | Comportamento demonstrado / dívida técnica | **P3** *(dívida de lint)* | `NV02` (gate incremental depende de base divergente) | Gate incremental `check_diff_ruff.py` | **E33** (avaliação de saneamento) → **E34** (CI e fechamento final) | `ABERTO` |
| **D18** | `_StoreStub.save_features()` em `tests/golden/test_gw_system.py:75` não aceita `metadata`, causando `TypeError` capturado em log | E02, E03, E07 | Log da E02 em `tests/golden/test_gw_system.py` | **Defeito reproduzido** em execução | **P3** *(stub de teste)* | não identificada | `tests/golden/test_gw_system.py` | **E17** (fechamento final) | `ABERTO` |
| **D19** | Book de produção utiliza apenas snapshots REST (`fapi/v1/depth`); não há order book contínuo (`snapshot + diff`, validação de sequência `U`/`u`/`pu`, detecção de lacunas, invalidação, ressincronização e replay determinístico) | E04, E05 | `config/settings.py:32` (`ORDERBOOK_WS_ENDPOINT` sem conexão em produção); `orderbook_analyzer/core.py:1243` | Comportamento demonstrado no código | **P1** *(integridade de microestrutura e book contínuo)* | a confirmar (`D01`, `D02`) | *Proposto:* máquina de estados `snapshot + diff` com replay determinístico | **E15** (fechamento final) | `ABERTO` |

---

## 2. Riscos e hipóteses `R01–R10`

| ID | Descrição | Origem | Evidência disponível | Classificação rigorosa | Prioridade proposta | Dependências | Teste / verificação | Etapa(s) e fechamento final | Status |
| :--- | :--- | :--- | :--- | :--- | :---: | :--- | :--- | :--- | :---: |
| **R01** | `avaliar_outcomes_pendentes` só dispara quando chega evento `!= "OrderBook"` (pode perder boundaries; no DB `30m`/`60m` estão 100% `NULL`) | E08 | `market_orchestrator.py:2924-2931`; `trading_bot.db` *(causa dos `NULL` no DB não reproduzida)* | Risco condicional | **P2** | não identificada | Simulação de ausência de sinal no boundary | **E23** (fechamento final) | `ABERTO` |
| **R02** | Retornos e rótulos (`OutcomeTracker`, `generate_dataset`, `train_model`) não descontam taxas, slippage nem funding | E08 | `outcome_tracker.py:226`, `generate_dataset.py:617`, `train_model.py:384` | Comportamento demonstrado / risco de modelo | **P2** | não identificada | Testes de rótulo líquido vs bruto | **E23** (fechamento final) | `ABERTO` |
| **R03** | `FeatureStore._seen_window_uids` é só em memória (duplicidade pós-restart) e buffer cresce sem teto rígido durante falha persistente | E07 | `data_processing/feature_store.py:83, 237-256` *(não reproduzido)* | Risco condicional | **P2** | a confirmar (`D08`) | Testes de restart e disco cheio/falha contínua | **E17** (idempotência pós-restart) → **E18** (teto/backpressure e fechamento final) | `ABERTO` |
| **R04** | `EventBus._queue` (`deque(maxlen=1000)`) descarta silenciosamente o mais antigo sem contador explícito de overflow | E07 | `events/event_bus.py:98, 104, 584` *(overflow não reproduzido)* | Risco condicional | **P2** | não identificada | Teste de overflow com contador | **E18** (fechamento final) | `ABERTO` |
| **R05** | `.pyd` instalado (`wheels_fix_20261211`, v`0.1.1`) está **`POSSIVELMENTE DEFASADO`** frente ao commit `35df244` (`2026-12-23`), não comprovadamente divergente | E02, E09, E12 | `direct_url.json` sem SHA de commit; `git show --stat 35df244` | Risco / item não verificado | **P2** | `NV01` (toolchain para rebuild/testes) | Toolchain + rebuild isolado + paridade | **E33** (rebuild/benchmark) → **E34** (validação CI e fechamento final) | `NÃO VERIFICADO` |
| **R06** | `macro_data_provider.py:432,876,936` consulta Spot (`api.binance.com/api/v3/ticker/24hr`) como fallback de dominância; efeito real na decisão não medido | E04 | `fetchers/macro_data_provider.py:432,876,936` | Risco condicional | **P2** | não identificada | Teste de isolamento/rotulagem Spot | **E14** (fechamento final) | `ABERTO` |
| **R07** | `flow_imbalance` em `orderbook_analyzer/core.py:2144-2157` é calculado sobre snapshot REST pontual (nome pode induzir interpretação de fluxo contínuo) | E05, E09 | `orderbook_analyzer/core.py:2144-2157` | Risco de semântica / documentação | **P3** | não identificada | Revisão de contrato e testes | **E22** (fechamento final) | `ABERTO` |
| **R08** | OFI L1/L5/L10, microprice e failed breakout não foram encontrados nas buscas realizadas no fluxo principal; `institutional/*.py` sem imports encontrados fora de `institutional/` | E09 | `git grep` E09 em `market_orchestrator/`, `data_processing/`, `flow_analyzer/`, `main.py` *(buscas limitadas **não provam ausência global**)* | Constatação / risco de escopo | **P3** | não identificada | Confirmação arquitetural e decisão na matriz | **E22** (fechamento final) | `ABERTO` |
| **R09** | Ausência de `tickSize`/`stepSize` via `exchangeInfo` nos módulos auditados | E06 | 0 ocorrências em `flow_analyzer/`, `orderbook_analyzer/`, `data_processing/` | Risco condicional | **P3** | não identificada | Verificar necessidade no book contínuo | **E14** (inventário) → **E15** (validação no book contínuo e fechamento final) | `ABERTO` |
| **R10** | Varredura de segredos da E11 cobriu apenas 8 padrões regex em linhas adicionadas dos 17 commits locais (**não prova ausência de segredos**) | E11 | Saída E11 (`0` achados nesses 8 padrões) | Item não verificado (cobertura parcial) | **P1 (pré-push)** | não identificada | `gitleaks`/`trufflehog` + revisão manual | **Pré-push / E34** (fechamento final) | `NÃO VERIFICADO` |
| **R11** | Matriz completa de fórmulas, unidades, janelas e consumidores de Order Flow ainda incompleta (complementa `R07` e `R08`, que cobrem apenas itens parciais) | E09 | Auditoria E09 em `flow_analyzer/`, `orderbook_analyzer/`, `market_analysis/`, `institutional/` | Lacuna documental / risco de consistência | **P2** | a confirmar (`D03`, `D14`) | Publicação da matriz versionada + testes de unidade/fórmula | **E22** (fechamento final) | `ABERTO` |

---

## 3. Itens `NÃO VERIFICADOS`

| ID | Descrição | Origem | Prioridade proposta (justificativa) | Como verificar | Etapa / decisão responsável | Status |
| :--- | :--- | :--- | :---: | :--- | :---: | :---: |
| **NV01** | `cargo test --offline`, `cargo fmt --check`, `cargo clippy` (`dlltool.exe: CreateProcess`, exit `101`; **causa exata não provada**) | E02, E12 | **P2** *(bloqueia validação de testes/binário Rust)* | Configurar toolchain completo (MSVC Build Tools ou MinGW completo) em build/CI isolado | **E33 / E34** (fechamento final em CI) | `NÃO VERIFICADO` |
| **NV02** | Gate incremental (`check_diff_ruff.py --base origin/main`), `ruff format --check .`, `mypy`, `benchmark`, `test-integration` e job exato `test-unit` do CI | E02, E12 | **P2** *(evita regressão não detectada pelo CI)* | Executar em clone com `origin/main` apontando para a `main` remota real (`74563cf...`) | **E34 (CI)** (fechamento final) | `NÃO VERIFICADO` |
| **NV03** | Ausência garantida de acesso à rede em nível de SO durante `tests/unit`, `tests/payload` e `tests/events` | E02 | **P2** *(garante testes herméticos sem efeito externo)* | Executar com guarda `no_network` global ou isolamento de rede no CI | **E18** (guarda local) → **E34** (isolamento CI) | `NÃO VERIFICADO` |
| **NV04** | Configuração e operação no servidor OCI | E03, E11 | **P1 (pré-produção)** *(impede operação real segura sem auditoria do host)* | Inspeção autorizada de ambiente/serviços/flags/logs no host OCI (sem expor segredos) | **E34** (fechamento final) | `NÃO VERIFICADO` |
| **NV05** | Registro explícito de `event_time` e `receive_time` nos eventos persistidos, cadeia completa de trades e **efeito/impacto das lacunas na janela** | E04, E05, E06, E09 | **P2** *(necessário para replay, latência real e elegibilidade de janela)* | Leitura direcionada + instrumentação na gravação bruta + testes de impacto de lacuna na janela | **E20** (gravação/cadeia) → **E22** (efeito nas features) | `NÃO VERIFICADO` |
| **NV06** | Tratamento interno linha a linha de book cruzado, vazio e `NaN`/`Inf` (testes existem mas não foram reabertos) | E05 | **P2** *(integridade de book em bordas inválidas)* | Revisar `test_orderbook_validate_snapshot.py` e código correspondente | **E15** (fechamento final) | `NÃO VERIFICADO` |
| **NV07** | Caminho `/ws/` antigo e tratamento de silêncio no stream de liquidações | E04, E06 | **P3** *(stream opcional/desabilitado por padrão)* | Conferir documentação oficial Binance USD-M + teste unitário de silêncio | **E18** (fechamento final) | `NÃO VERIFICADO` |
| **NV08** | Proteção de `decision_eligible`/`AUDIT_ONLY` dentro de `ai_runner.py` e consumidores fora de `shadow_runtime`/`execution_sink` | E06, E11 | **P1 (se `AI_ENABLED=True`)** *(evita decisão de IA com dado contaminado)* | Leitura e teste de integração `window_processor` → `ai_runner` | **E16** (trava) → **E29** (fechamento final) | `NÃO VERIFICADO` |
| **NV09** | Ligação do `OutcomeTracker` com **outros caminhos de treino** e pontos de entrada indiretos além dos dois scripts já nomeados (`scripts/analytics/feature_value_validator.py` e `hardened_feature_evaluator.py`, que não esgotam a verificação) | E08, E10 | **P2** *(evita caminho paralelo de treino sem correções)* | Leitura direta desses dois scripts + varredura de referências indiretas/dinâmicas a `OutcomeTracker` e `signal_outcomes` em todo o repositório | **E26** (fechamento final) | `NÃO VERIFICADO` |
| **NV10** | Origem Spot vs Futures dos arquivos históricos em `dados/` e `features/` (além dos nomes de colunas) | E04, E07, E08 | **P2** *(evita uso acidental de dado Spot em treino)* | Comparação amostral de preços com klines Spot vs Futures | **E24** (fechamento final) | `NÃO VERIFICADO` |
| **NV11** | Ativação/consumo externo das métricas Prometheus em produção | E12 | **P3** *(visibilidade operacional)* | Verificar endpoint `/metrics`/scrape e dashboards | **E19** (testes locais) → **E34** (produção) | `NÃO VERIFICADO` |
| **NV12** | Destino dos arquivos ignorados criados na cópia `F:\robo_e02_baseline` (`rust/target/`, `.coverage`, `coverage_html/`, logs) | E12 | **P3** *(higiene local sem impacto em produção)* | Não apagar nem mover automaticamente; aguardar decisão sobre manter/arquivar/limpar | **Decisão explícita do usuário** | `NÃO VERIFICADO` |

---

## 4. Controles positivos já evidenciados (baseline E02–E12)

- `pytest tests/unit -m "not network"`: **`3856 passed, 5 skipped, 1 xfailed`** (E02).
- `pytest tests/payload`: **`387 passed`** (E02).
- `pytest tests/events`: **`375 passed, 2 skipped`** (E02).
- `pytest tests/golden`: **`24 passed`** com guarda `no_network` `autouse=True` em `conftest.py` (E02).
- Flags seguras por padrão: `AI_ENABLED=False`, `HYBRID_ENABLED=False`, `PAPER_SHADOW_ENABLED=False` (`test_ai_enabled_gate.py`, E03/E11).
- Nenhum caminho de ordem real encontrado em busca estática (`ccxt`, `python-binance`, `/fapi/v1/order`, `/api/v3/order`, E03/E04/E11 — *"não encontrado" ≠ "impossível"*).
- Gate `valid_for_futures` / `ml_stale` fail-closed em `payload_builder_compact.py` e `ml/hybrid_decision.py` (`test_ml_eligibility.py`, `test_ml_stale_neutralization.py`, E04/E10).
- `paper_trading`: kill switch (`positions.py`, `ledger.py`), circuit breaker (`execution_sink.py`), gate de continuidade (`test_continuity_paper_gate.py`) e recovery de perda diária fail-closed (`test_daily_loss_recovery_c3_5_3.py` — 33 passed, E11).
- `ContinuityTracker` detecta salto de `aggTrade` ID e arma warmup pós-reconexão de 3 janelas (`AUDIT_ONLY`, E06/E07).
- `TradeDeduplicator` (`test_trade_dedup.py`) e `AsyncTradeBuffer` (`test_trade_buffer_integrity.py`) com accounting de overflow/shutdown (E06/E07).
- `add_future_prices` em `ml/generate_dataset.py:610-614` respeita `segment_id` (E08).
- `OutcomeTracker` boundary-only fail-closed e `UPDATE` condicional (`test_outcome_tracker_boundary.py`, `test_outcome_tracker_direction_aware.py`, E08).
- `.gitignore:31-33` protege `.env`, `.env.local`, `.env.*.local`; nenhum arquivo sensível rastreado (E11).
- Testes de paridade Python × Rust (`test_heatmap_golden_semantics.py`, `test_numeric_fail_closed_contract.py`, `test_orderbook_rust_microstructure.py`) passaram na E02 contra o `.pyd` instalado (`R05`: possivelmente defasado).

---

## 5. Conferência de cobertura de `docs/CONTROLE_ETAPAS.md`

Contagem exata verificada: **68 entradas** com marcador `- ` sob as seções `## Pendencias*` de `docs/CONTROLE_ETAPAS.md` (todas mapeadas abaixo; nenhuma sem correspondência):

- **Baseline E02:** erro metadata → esclarecido (stub) + `D18` + `D08`; cargo/`dlltool`/`.pyd` → esclarecido (`CreateProcess`) + `NV01` + `R05`; gate/mypy/format/bench/integ → `NV02`; ausência de rede → `NV03`; ruff 2917 → `D17`.
- **E03:** ML Spot → `D04`; cadeia WS → `NV05`; flag `paper_trading/shadow` → **esclarecida** (`PAPER_SHADOW_ENABLED=False`); `quant_model` → **esclarecido** (`ai_payload_builder.py:956`, `analyzer_qwen.py`); OCI → `NV04`.
- **E04:** book somente REST → `D19` (`E15`); sem `market_type`/`exchange`/`source_stream` → `D13`; `event_time`/`receive_time` → `NV05`; `macro_data_provider` Spot → `R06`; `clock_sync` Spot → `D15`; consumidores `prob_up` → **esclarecido em parte** + `D04`/`D16`; liquidações `/ws/` → `NV07`; cadeia WS → `NV05`; histórico em disco → `NV10`.
- **E05:** `_worker` cache antigo → `D01`; offset negativo → `D02`; frequência REST/E/T/recebimento → **esclarecido em parte** (`5.0s`/`1.5s`) + `NV05`; book cruzado/vazio/NaN/Inf → `NV06`; `flow_imbalance` → `R07`.
- **E06:** regra de borda vs `e0fad79` → `D11` *(divergência)*; `clock_sync` Spot → `D15`; warmup `AUDIT_ONLY` consumidores → `NV08`; recebimento/lacunas → `NV05`; `tickSize`/`stepSize` → `R09`; silêncio liquidações → `NV07`.
- **E07:** duplicação multi-data → `D08`; escrita não-atômica → `D08`; crescimento de buffer → `R03`; idempotência pós-restart/concorrência → `R03`/`D08`; `feature_quality` ausente → `D12`; origem histórico → `NV10`; descarte `EventBus` → `R04`; erro metadata → esclarecido + `D18`.
- **E08:** leakage pré-split → `D05`; sem purge/embargo → `D06`; `shift` sem segmento → `D07`; `OutcomeTracker` fail-open → `D09`; sem custos/funding → `R02`; `15/18` sem `window_uid` → `D13`; outros caminhos treino → `NV09`; agendamento boundary → `R01`.
- **E09:** corte CVD/baleias/setores → `D03`; fallback `0.0` → `D10`; matriz fórmulas → `R11` (+ `R07`, `R08`, `E22`); recebimento/lacunas → `NV05`; paridade Rust → `R05`; OFI/microprice/failed breakout → `R08`.
- **E10:** `HYBRID_ENABLED=True` Spot → `D04`; consumidores `prob_up` → **esclarecido** + `D04`; `_ml_usable` diverge → `D14`; caminhos indiretos treino → `NV09`; leakage/purge/shift → `D05`/`D06`/`D07`.
- **E11:** elegibilidade IA → `NV08`; modelo Spot híbrida → `D04`; varredura segredos → `R10`; OCI → `NV04`; paper shadow global → `NV08`.
- **E12:** `cargo test` `CreateProcess` → `NV01`; `.pyd` possivelmente defasado → `R05`; job exato CI → `NV02`; gate incremental / formatação / `mypy` / benchmark / integração → `NV02`, **`cargo fmt` / `cargo clippy` → `NV01`**; métricas produção → `NV11`; arquivos ignorados na cópia → `NV12`.

---

## 6. Bloqueadores resumidos

- **Uso financeiro real:** **BLOQUEADO** (sem executor real nem reconciliação com exchange; `D01–D04`, `D19`, `R02`, `NV04`; nenhuma operação real sem todos os gates e decisão explícita do usuário).
- **Treinamento e promoção ML:** **BLOQUEADO** (`xgb_model_latest.json` Spot `n=9`; `D05–D07`, `D12`, `D13`, `R01–R02`, `NV09`).
- **Habilitação de modelo Spot para Futures:** **BLOQUEADA** até proteção comprovada em runtime (`D04`, `E16`, `E28`) — não habilitar `HYBRID_ENABLED=True` com modelo Spot.
- **Uso de book inseguro para decisões:** **PROIBIDO** (qualquer book velho, vazio, cruzado, com offset inválido ou após rollback para REST permanece bloqueado como `AUDIT_ONLY`).
- **Coleta de dados para pesquisa/ML:** **BLOQUEADA ATÉ `E14–E17`/`E20`/`E21`** (`D01–D03`, `D08`, `D13`, `D15`, `D19`, `NV05`).
- **Qualquer `push`:** **BLOQUEADO** até revisão dedicada de segredos (`R10`), confirmação do remoto correto (`rust`) e autorização explícita do usuário.


---

## 7. Pendências abertas registradas na E14.1

- **Fallbacks fixos `51.5` / `17.2` e exemplo `"45.0%"`:** verificar `fetchers/macro_data_fetcher.py:119-120` e `common/ai_payload_integrator.py:81` (`ABERTO`, etapa `E14.3`).
- **`safe_value` com ausência:** confirmar que `safe_value(btc_dom)` / `safe_value(eth_dom)` em `fetchers/macro_data_provider.py:1047-1048` preserva `None`/ausência sem converter para zero (`ABERTO`, etapa `E14.3`).
- **Produtores fora da lista da `E14.4`:** confirmar que não há outros produtores/escritores de eventos, features ou outcomes além dos mapeados (`ABERTO`, etapa `E14.4`).
- **Rollback do SQLite sem perder registros novos:** definir estratégia de rollback da migração `E14.4` que preserve registros gravados após o backup pré-migração (`ABERTO`, etapa `E14.4`).
- **Caminhos que possam contornar o gate da `E14.5`:** verificar se algum consumidor publica ou toma decisão sem passar por `window_processor.py` (`ABERTO`, etapa `E14.5`).
- **Limitação do inventário de URLs:** o inventário da E14 foi limitado a regex `https?://|wss?://` nos diretórios selecionados e **não cobre SDKs nem imports dinâmicos** (`ABERTO`, etapa `E14`).
- **`market_type` declarado não é confrontado com a URL:** `ComponentProvenance` / `validate_provenance` ainda não recebem nem confrontam a URL real do endpoint contra o `market_type` declarado (`ABERTO`, etapa `E14.4`).


---

## 8. Registro E14.1 encerrada e pendências da E14.2 (E16)

- **E14.1:** **`ENCERRADA`** (commits locais `2bf9d59` e `a9379ee` na branch `feat/e14-isolamento-futures`; 44 testes unitários e `ruff check` aprovados).
- **E14.2:** em execução (`monitoring/clock_sync.py` migrado para `https://fapi.binance.com/fapi/v1/time`, ordem de inicialização da thread e `stop()` em `BOT_TEST_MODE`). **`D15` continua `ABERTO`** até o fechamento previsto (`E14` → `E16`).
- **Novas pendências registradas para `E16` (identificadas na revisão de `monitoring/clock_sync.py`):**
  - **Offset antigo sem expiração:** em falhas de sincronização subsequentes, `ClockSync` mantém indefinidamente o último `_offset_sec` e `_is_synced = True` sem checar idade de `_last_sync` (`ABERTO`, etapa `E16`).
  - **Uso de horário local sem sincronização:** enquanto `_is_synced` é `False` (falha inicial), `get_server_time_ms()` retorna `int(time.time() * 1000)` usando offset `0.0` silenciosamente (`ABERTO`, etapa `E16`).

---

## 9. Registro E14.2 / E14.3

- **E14.2 (ENCERRADA COM LIMITAÇÃO):** Endpoint de `monitoring/clock_sync.py` alterado para `https://fapi.binance.com/fapi/v1/time` (commit `8472be3`) e inicialização de thread / `stop()` em `BOT_TEST_MODE` corrigidos (commit `9a87d2b`). Limitação: endpoint não testado em rede real.
- **E14.3 (CONCLUÍDA LOCALMENTE):**
  - Removido todo uso de `api.binance.com/api/v3/ticker/24hr` para dominância em `fetchers/macro_data_provider.py`, incluindo `_calculate_dominance_async` e `_calculate_dominance_sync` (sem chamadores externos).
  - BTC e ETH passam a vir de uma única chamada `https://api.coingecko.com/api/v3/global` protegida por `asyncio.Lock` por event loop, timeout e rate limit (`coingecko: 2.0s`). Falha, chave ausente ou valor inválido retornam `None` (nunca `0.0`, `51.5` ou `17.2`), sem gravar no cache de dominância, com motivo registrado em `_last_dominance_error` e log `WARNING` (sem novas chaves em `macro_data`).
  - Corrigido `TypeError` em `market_analysis/regime_detector.py` (`_analyze_dominance`) no commit `e8c2846`, posteriormente **desfeito** neste ajuste porque reativava `RegimeBasedRules.should_trade()` em `market_orchestrator.py:2275`.
- **Pendências registradas / preservadas no backlog (E14.3 / E16 / E18):**
  - **`TypeError` em `_analyze_dominance()` (`ABERTO`, destino `E16`):** regime descartado silenciosamente (`regime_analysis = {}`) em `market_orchestrator/ai/ai_payload_builder.py:847-849`; a correção foi desfeita porque reativava `should_trade()` em runtime.
  - **Dado ausente tratado como neutro (`ABERTO`, destino `E16`):** sem dados, `detect_regime()` gera `TRANSITION` / `NORMAL_VOL` / `risk_score=0.0`, sem distinção de neutro, inclusive no payload da LLM (`analyzer_qwen.py:2139-2151,2485-2493`).
  - **Falha da CoinGecko não é cacheada (`ABERTO`, destino `E18`):** pode gerar chamadas repetidas à CoinGecko `/global` sob falhas ou concorrência (avaliar na `E18`).
  - `0.0` fabricado em `fetchers/macro_data_fetcher.py:134-136` (`.get("btc", 0)` / `"eth"` / `"usdt"`; módulo não importado em runtime).
  - Exemplo `"45.0%"` em `common/ai_payload_integrator.py:81` (somente `example_usage()`).
  - Dominâncias fixas em `None` em `market_orchestrator/ai/ai_payload_builder.py:805-807`.

---

## 10. Fechamento da E14.3 (`APROVADA COM LIMITAÇÕES`)

- **Status:** `APROVADA COM LIMITAÇÕES`.
- **Comparação offline isolada (`F:\TEMP_TESTES_E14_nao_editar\`, removida):**
  - `antes` (`28ae5f5`): `7 failed, 4499 passed, 7 skipped, 1 xfailed in 389.06s (0:06:29)`
  - `depois` (`HEAD`): `7 failed, 4568 passed, 7 skipped, 2 xfailed in 391.17s (0:06:31)` (`+69 passed`, `+1 xfailed` esperado)
  - **0 falhas novas**, **0 corrigidas**.
  - **7 falhas antigas (idênticas):** `test_endpoint_health_200_degraded`, `test_endpoint_health_200_saudavel`, `test_endpoint_health_503_unhealthy`, `test_endpoint_metrics_continua_disponivel`, `test_post_webhook_metodo_post_content_type_e_body`, `test_gw1_system_shape_real_end_to_end`, `test_gw4_system_missing_end_to_end`.
  - **8 exclusões (subprocessos com `env=` próprio ou executável não-Python):** `tests/events/test_fallback_reconciler_consolidated_integration.py`, `tests/events/test_fallback_reconciliation_crash_matrix.py`, `tests/events/test_fallback_reconciliation_transactional.py`, `tests/events/test_fallback_reconciliation_transactional_h2.py`, `tests/unit/meta/test_gitignore.py`, `tests/unit/test_ai_enabled_gate.py`, `tests/unit/test_env_policy.py`, `tests/unit/test_events_import_isolation_inc5c3b.py`.
- **Limitações registradas:**
  - `tests/integration` não executada;
  - CoinGecko (`/global`) e `fapi/v1/time` não testados em rede real;
  - `TypeError` em `_analyze_dominance()` permanece `ABERTO` com destino `E16`.

---

## 11. Pendências em investigação — E14.4

- **Origens e produtores ainda não rastreados até a gravação** (`ABERTO / EM INVESTIGAÇÃO`, destino `E14.4`).
- **Necessidade de representar múltiplas fontes em um mesmo evento** (`ABERTO / EM INVESTIGAÇÃO`, destino `E14.4`).
- **Risco de migração automática sem backup — ainda não confirmado** (`ABERTO / EM INVESTIGAÇÃO`, destino `E14.4`).
- **Código literal e inventário completo de consultas SQL pendentes** (`ABERTO / EM INVESTIGAÇÃO`, destino `E14.4`).
- **Propagação de proveniência ao Parquet do `FeatureStore` ainda sem plano** (`ABERTO / EM INVESTIGAÇÃO`, destino `E14.4`).
