# Roteiro de Implantação e Auditoria (E01–E34)

> **Referência de auditoria:** `F:\robo_e02_baseline` (commit `28ae5f5d6d82cf87338b707dc08d134dad02e99b`)
> **Projeto oficial:** `F:\robo_sistema.binace( COM SISTEMA RUST).api` (remoto oficial `rust`)
> **Estado de governança:** `E01–E12` concluídas em modo somente leitura; **`E13` = `APROVADA COM LIMITAÇÕES`**; **`E14–E34` permanecem `PENDENTES` — a aprovação da E13 não autoriza E14 nem qualquer implementação.**

## Regras transversais de governança

1. **Rollback para REST não autoriza decisão com book inseguro:** qualquer retorno temporário do livro contínuo para snapshots REST serve apenas para observação/coleta degradada com marcação explícita de frescor; sinais com book velho, ausente, cruzado ou não comprovadamente válido devem continuar bloqueados (fail-closed / `AUDIT_ONLY`).
2. **Extensão Rust (`.pyd`):** o binário instalado no `.venv` (`robo_sistema_binance_native-0.1.1`, origem `wheels_fix_20261211`, SHA-256 `d83e19aaccdda7c1121344a19c452ed7830a4593c27b7f68971761e98718b78f`, sem SHA de commit embutido) está **`POSSIVELMENTE DEFASADO`** em relação ao commit `35df244` (`2026-12-23`), **não** comprovadamente divergente.
3. **Segredos:** a varredura local limitada da E11 (8 padrões regex apenas em linhas adicionadas dos 17 commits locais não enviados) **não prova ausência de segredos**.
4. **Push:** nenhum `push` ocorre sem revisão dedicada de segredos (`gitleaks`/`trufflehog` + revisão humana), confirmação do repositório remoto correto (`rust`) e autorização explícita do usuário.
5. **Status das decisões futuras:** todos os objetivos, dependências, critérios de aceite e rollbacks das etapas **`E14–E34`** abaixo são **`PROPOSTAS`**, **não aprovadas** para execução até autorização explícita por etapa.

---

## Fases concluídas (Auditoria e Baseline — E01–E13)

| Etapa | Título | Estado (conforme `docs/CONTROLE_ETAPAS.md`) | Evidência principal |
| :---: | :--- | :--- | :--- |
| **E01** | Fixar referência da auditoria | `APROVADA` | Commit `28ae5f5`, branch `main`, remotos `origin`/`rust`, `stash@{0}`, 17 commits locais fora dos remotos, manifestos `o1`/`r1` idênticos em `config/` e `HEAD:dados/`. |
| **E02** | Baseline de testes e lint | `APROVADA com limitações` | `tests/unit`: `3856 passed, 5 skipped, 1 xfailed`; `tests/payload`: `387 passed`; `tests/events`: `375 passed, 2 skipped`; `tests/golden`: `24 passed`; `ruff check .`: `2917` erros; `cargo test --offline`: exit `101`. |
| **E03** | Mapa do fluxo real | `APROVADA com limitações` | `main.py` → `EnhancedMarketBot` → `window_processor.py` → `FeatureStore.save_features` (aceita `metadata`); `capabilities.py` é contrato de constantes; `AI_ENABLED=False`, `HYBRID_ENABLED=False`, `PAPER_SHADOW_ENABLED=False`; nenhum caminho de ordem real encontrado. |
| **E04** | Auditoria Spot × Futures | `APROVADA com limitações` | Fluxo principal USD-M Futures; `ORDERBOOK_WS_ENDPOINT` não usado em produção; `macro_data_provider.py` e `clock_sync.py` usam Spot; modelo `xgb_model_latest.json` é `spot` (`n=9`, `valid_for_futures=False`). |
| **E05** | Auditoria do Order Book | `APROVADA com limitações` | Book somente REST (`fapi/v1/depth`); `_worker` grava cache sem validar `exchange_ms`/idade (`D01`); sem rejeição de offset negativo excessivo (`D02`); `flow_imbalance` calculado sobre snapshot REST (`R07`). |
| **E06** | Tempo, duplicidade e precisão | `APROVADA com limitações` | `T` define agregação/ordenação da janela; `ContinuityTracker` detecta saltos de `aggTrade` ID e arma warmup pós-reconexão; `clock_sync` (Spot) convive com `time_manager` (Futures); `Decimal` em `flow_analyzer/`; ausência de `tickSize`/`stepSize` via `exchangeInfo`. |
| **E07** | Feature Store, persistência e concorrência | `APROVADA com limitações` | `_flush()` multi-data retém partições já gravadas se outra data falhar (`D08`); escrita direta sem `tmp`+`rename` nem `Lock`; `_seen_window_uids` só em memória; 12 Parquets em `features/` sem `feature_quality` de warmup ML (`D12`); `EventBus._queue` sem contador de overflow (`R04`). |
| **E08** | Outcome Tracker e origem dos rótulos | `APROVADA com limitações` | `signal_outcomes` (18 linhas; 15 com `window_uid=NULL`; 30m/60m 100% `NULL`; sem `market_type`/`exchange`/`source_stream`); desconectado do treino ML; `ml/train_model.py` com leakage pré-split (`D05`), sem purge/embargo (`D06`) e `shift` cruzando segmentos (`D07`); `register_signal` fail-open (`D09`); sem custos/funding (`R02`). |
| **E09** | Auditoria das features de Order Flow | `APROVADA com limitações` | CVD/baleias/setores sem corte em `close_ms` (`D03`); `_get_fallback_metrics` retorna `0.0` em erro (`D10`); `anchor_ts` diverge de `e0fad79` (`D11`); `institutional/*.py` isolado; OFI L1/L5/L10, microprice e failed breakout ausentes no fluxo principal (`R08`); testes de paridade Rust executados contra `.pyd` possivelmente defasado (`R05`). |
| **E10** | Modelos e treinamento ML | `APROVADA com limitações` | `xgb_model_latest.json` idêntico por SHA-256 a `xgb_model_20251207_233228.json`; `predict()` executa modelo Spot se `HYBRID_ENABLED=True` (`D04`); `semantic_payload_builder_v3.py` inativo (`D16`); divergência `_ml_usable` `>=5` vs `>=7` e docstrings desatualizadas (`D14`). |
| **E11** | IA, decisão, risco e execução | `APROVADA com limitações` | `PAPER_SHADOW_ENABLED=False` por padrão (`paper_trading/factory.py`); kill switch, circuit breaker e startup fail-closed testados; `shadow_runtime` e `execution_sink` respeitam `decision_eligible`/`AUDIT_ONLY`; nenhum caminho de ordem real encontrado; varredura limitada (8 regex) com 0 achados nos 17 commits locais (`R10`). |
| **E12** | Rust, observabilidade e CI | `APROVADA com limitações` | `cargo test --offline` (exato, com `dlltool` no `PATH` do processo) falhou com exit `101` (`CreateProcess`); `direct_url.json` sem SHA de commit (`R05`); `ruff 0.17.4` e `mypy 2.4.1` presentes no `.venv`; benchmarks com p50/p95/p99 identificados; arquivos ignorados preservados na cópia (`rust/target/` etc.). |
| **E13** | Consolidação e priorização | `APROVADA COM LIMITAÇÕES` | Consolidação neste documento e em `docs/BACKLOG_AUDITORIA.md`. Item 16 permanece parcialmente coberto/aberto; demais achados mantêm status individuais; E14 não autorizada. |

---

## Etapas futuras (E14–E34) — `PENDENTES` / `PROPOSTAS`

> [!IMPORTANT]
> Todas as especificações abaixo são **`PROPOSTAS`**. Nenhuma etapa `E14–E34` está aprovada ou autorizada para execução de código.

### E14 — Isolamento Futures (`PENDENTE` | `PROPOSTA`)
- **Escopo:** isolamento estrito de fontes de mercado USD-M Futures; proveniência obrigatória (`market_type`, `exchange`, `source_stream`) nos eventos e registros; tratamento do fallback Spot em `macro_data_provider.py`; unificação de relógio (`clock_sync` Spot vs `time_manager` Futures); avaliação de `tickSize`/`stepSize` via `exchangeInfo`.
- **IDs relacionados:** `D13`, `D15`, `R06`, `R09`.
- **Dependências:** aprovação da `E13`.
- **Critérios de aceite (PROPOSTA):** todos os novos eventos/registros carregam `market_type`, `exchange` e `source_stream`; nenhuma fonte Spot alimenta features, relógios ou baselines do fluxo Futures sem rótulo explícito e bloqueio de contaminação; testes de contrato de proveniência aprovados.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes de contrato garantindo `market_type`/`exchange`/`source_stream` nos eventos emitidos, bloqueio ou rotulagem explícita do fallback Spot em `macro_data_provider.py` e uso exclusivo do relógio Futures.
- **Rollback (PROPOSTA):** reverter commits aditivos de schema mantendo compatibilidade de leitura com arquivos legados; manter coleta rotulada como não elegível para treino se houver dúvida.

### E15 — Book contínuo (snapshot + diff), cache seguro e replay (`PENDENTE` | `PROPOSTA`)
- **Escopo:** implementar **order book contínuo via snapshot REST + diff depth WebSocket**, com validação de sequência (`U`/`u`/`pu`), detecção de lacunas, invalidação automática e ressincronização com **replay determinístico** (`D19`). Incluir também os **dois ajustes do cache REST**: `D01` (`_worker` não grava snapshot velho, ref. `3eefd7a`) e `D02` (rejeição de offset negativo excessivo no fechamento, ref. `57fccfc`).
- **IDs relacionados:** `D01`, `D02`, `D19`, `NV06`.
- **Dependências:** `E14`.
- **Critérios de aceite (PROPOSTA):** testes equivalentes a `test_orderbook_worker_cache.py` e `test_orderbook_request_at_close.py` aprovados; máquina de estados `snapshot + diff` validada por replay determinístico (lacuna → invalida → ressincroniza; zero book cruzado, vazio ou velho aceito como válido).
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes equivalentes a `test_orderbook_worker_cache.py` (`D01`) e `test_orderbook_request_at_close.py` (`D02`), revisão de `test_orderbook_validate_snapshot.py` (`NV06`) e teste de replay determinístico `snapshot + diff` cobrindo sequência válida, lacuna, invalidação e ressincronização.
- **Rollback (PROPOSTA):** chave de configuração para desativar book contínuo e reverter commits de `orderbook_wrapper.py`/`settings.py`. **Atenção:** rollback para REST **não autoriza decisão com book inseguro** (qualquer snapshot stale/inválido permanece bloqueado como `AUDIT_ONLY`).

### E16 — Bloqueio seguro (fail-closed) (`PENDENTE` | `PROPOSTA`)
- **Escopo:** corte temporal de CVD/baleias/setores no fechamento (`D03`, ref. `30d5d99`); bloqueio de modelo Spot/stale em `MLInferenceEngine.predict()` e `predict_up_probability()` (`D04`); fail-closed em `OutcomeTracker.register_signal` (`D09`) e `_get_fallback_metrics` (`D10`); alinhamento explícito da regra de borda inicial/final (`D11`, vs `e0fad79`); verificação de `decision_eligible`/`AUDIT_ONLY` na camada de IA (`ai_runner.py`, `NV08`); alinhamento de `_ml_usable` (`D14`) e revisão do módulo inativo `semantic_payload_builder_v3.py` (`D16`).
- **IDs relacionados:** `D03`, `D04`, `D09`, `D10`, `D11`, `D14`, `D16`, `NV08`.
- **Dependências:** `E15`.
- **Critérios de aceite (PROPOSTA):** nenhum fallback numérico `0.0` em erro; `predict()` recusa modelo `valid_for_futures=False` mesmo com `HYBRID_ENABLED=True`; trades com `T >= close_ms` não contaminam CVD/baleias/setores; testes de borda inicial/final e elegibilidade na IA aprovados.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes de corte de CVD/baleias/setores (`D03`), teste com `HYBRID_ENABLED=True` + modelo Spot (`D04`), fail-closed sem `continuity` (`D09`) e sob erro em `_get_fallback_metrics` (`D10`), testes de borda inicial/final (`D11`), paridade `_ml_usable` (`D14`) e integração `window_processor` → `ai_runner` (`NV08`).
- **Rollback (PROPOSTA):** reverter cada commit modular isoladamente; manter `HYBRID_ENABLED=False` e `AI_ENABLED=False`.

### E17 — Persistência segura (`PENDENTE` | `PROPOSTA`)
- **Escopo:** corrigir `FeatureStore._flush()` para remover partições já gravadas antes de reportar erro parcial multi-data; escrita atômica (`.tmp` + `os.replace`); `threading.Lock`; retry/quarentena; persistência/estratégia de idempotência entre reinícios; corrigir `_StoreStub.save_features()` em `tests/golden/test_gw_system.py:75` (`D18`).
- **IDs relacionados:** `D08`, `D18`, `R03`.
- **Dependências:** `E14`.
- **Critérios de aceite (PROPOSTA):** falha parcial em lote multi-data não duplica linhas; interrupção de escrita não deixa `.parquet` parcial; `tests/golden/test_gw_system.py` executa sem `TypeError` no log; testes de concorrência aprovados.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** teste de falha parcial em lote multi-data sem duplicação, teste de troca atômica (`.tmp` + `os.replace`), teste de concorrência em `_flush()`, teste de idempotência após restart e reexecução de `tests/golden/test_gw_system.py` sem `TypeError` (`D18`).
- **Rollback (PROPOSTA):** reverter `data_processing/feature_store.py` e `_StoreStub` preservando Parquets já gravados.

### E18 — Filas e reconexão (`PENDENTE` | `PROPOSTA`)
- **Escopo:** limite rígido e política de backpressure do `FeatureStore.buffer` sob falha persistente (`R03`); contador explícito de descarte no `EventBus._queue` (`R04`); tratamento e alerta de silêncio no stream de liquidações e conferência do caminho `/ws/` (`NV07`); verificação de isolamento de rede nos testes (`no_network`, `NV03`).
- **IDs relacionados:** `R03`, `R04`, `NV03`, `NV07`.
- **Dependências:** `E17`.
- **Critérios de aceite (PROPOSTA):** nenhum descarte silencioso em filas críticas; comportamento sob overflow, falha persistente de disco e silêncio de liquidações comprovado por testes unitários.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes unitários de overflow no `EventBus` com contador (`R04`), teto de buffer sob falha persistente (`R03`), silêncio no stream de liquidações (`NV07`) e execução da suíte com guarda global `no_network` (`NV03`).
- **Rollback (PROPOSTA):** reverter commits de `event_bus.py`, `feature_store.py` e `binance_liquidation_stream.py`.

### E19 — Observabilidade e p50/p95/p99 (`PENDENTE` | `PROPOSTA`)
- **Escopo:** confirmar ativação e consumo em produção das métricas Prometheus (conexão, lacunas, filas, descarte, book stale, latência e persistência) e estruturar medições de latência **p50/p95/p99** ponta a ponta (ingestão → book → janela → persistência → decisão shadow).
- **IDs relacionados:** `NV11`.
- **Dependências:** `E18`.
- **Critérios de aceite (PROPOSTA):** métricas críticas exportadas e verificadas em teste de integração local; relatório de baseline p50/p95/p99 reproduzível offline.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** teste offline de emissão/incremento das métricas em cenário de lacuna, overflow e book stale; execução documentada do harness offline de latência reportando p50/p95/p99 e tamanho de amostra.
- **Rollback (PROPOSTA):** desabilitar exportadores/coleta adicional mantendo logs estruturados existentes.

### E20 — Gravação de trades e depth brutos Futures (`PENDENTE` | `PROPOSTA`)
- **Escopo:** gravador determinístico e append-only de mensagens brutas USD-M Futures (`aggTrade` e `depth` snapshot + diffs) com timestamps de evento e recebimento (`event_time`, `receive_time`), `market_type`, `exchange`, `source_stream` e `schema_version`, permitindo replay offline exato.
- **IDs relacionados:** `D13`, `NV05`.
- **Dependências:** `E14`, `E15`, **`E16`**, `E17`.
- **Critérios de aceite (PROPOSTA):** gravação sem bloqueio no hot path; validação de integridade e replay bit-determinístico de uma sessão capturada.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** teste de escrita/leitura round-trip de sessão sintética (`aggTrade` + `depth` snapshot/diff) verificando `event_time`, `receive_time`, `market_type`, `exchange`, `source_stream` e `schema_version`; teste de replay bit-determinístico comparando saída do book/fluxo.
- **Rollback (PROPOSTA):** flag para desligar gravação bruta sem interromper o restante do pipeline.

### E21 — Piloto de dados históricos Futures (`PENDENTE` | `PROPOSTA`)
- **Escopo:** executar **piloto de dados históricos USD-M Futures** verificando explicitamente **fonte oficial, cobertura temporal, licença/termos de uso, lacunas, integridade e proveniência** (`market_type`, `exchange`, `source_stream`, `schema_version`). Eventual **coleta piloto ao vivo** (somente observação, sem ordens, com `E14–E20` ativas) é uma **atividade complementar distinta** — **não substitui** o piloto de dados históricos.
- **IDs relacionados:** validação integrada de `E14–E20`.
- **Dependências:** `E19`, `E20`.
- **Critérios de aceite (PROPOSTA):** piloto histórico com fonte, cobertura, licença, taxa de lacunas, integridade e proveniência aprovados pelo usuário (e, se houver coleta piloto ao vivo separada, relatório próprio de continuidade, reconexões, idade do book e `p50/p95/p99`).
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** manifesto do piloto histórico (fonte, período, cobertura, licença/termos, taxa de lacunas, checksums, proveniência sem Spot); opcionalmente, checklist separado da sessão piloto ao vivo (duração, reconexões, `p50/p95/p99`, `AUDIT_ONLY`, integridade de Parquet/JSONL).
- **Rollback (PROPOSTA):** encerrar piloto e descartar/quarentenar artefatos sem promover para treino.

### E22 — Features versionadas (`PENDENTE` | `PROPOSTA`)
- **Escopo:** fechar matriz completa de fórmulas, unidades, janelas e consumidores de Order Flow (`R11`); versionar schema de features; revisar nomenclatura de `flow_imbalance` em snapshot REST (`R07`); decidir sobre `institutional/*.py` e implementação (ou exclusão) de OFI L1/L5/L10, microprice e failed breakout (`R08`); alinhar docstrings de `feature_calculator.py` (`D14`).
- **IDs relacionados:** `D03`, `D14`, `R07`, `R08`, `R11`.
- **Dependências:** `E15`, `E16`, `E21`.
- **Critérios de aceite (PROPOSTA):** cada feature versionada possui definição matemática, unidade, janela, fonte (snapshot vs fluxo contínuo) e testes unitários/paridade.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** matriz publicada e versionada + testes unitários cobrindo fórmula, unidade e comportamento sob dado ausente/`NaN`/`Inf` de cada feature ativa.
- **Rollback (PROPOSTA):** manter versão anterior do contrato de features selecionável por versão.

### E23 — Rótulos 1s/5s/15s/60s com custos e revisão dos outcomes existentes (5m/15m/30m/60m) (`PENDENTE` | `PROPOSTA`)
- **Escopo:** definir e implementar **novos rótulos multi-horizonte (`1s`, `5s`, `15s`, `60s`)** descontando taxas, slippage e funding (`R02`); garantir separação por `segment_id` no `shift` (`D07`); **separadamente**, revisar os **outcomes existentes de `5m`, `15m`, `30m` e `60m`** em `signal_outcomes` (18 registros, sendo 15 com `window_uid=NULL`, `30m`/`60m` 100% `NULL`, sem `market_type`/`exchange`/`source_stream`), o agendamento de `evaluate_pending_outcomes` (`R01`) e o fail-closed de `register_signal` (`D09`).
- **IDs relacionados:** `D07`, `D09`, `R01`, `R02`.
- **Dependências:** `E16`, `E20`, `E22`.
- **Critérios de aceite (PROPOSTA):** rótulos `1s/5s/15s/60s` (brutos e líquidos) reproduzíveis, zero cruzamento de lacunas, perda de boundary explicitamente marcada como `NULL`; outcomes existentes de `5m/15m/30m/60m` auditados, isolados ou documentados sem mistura silenciosa com os novos rótulos.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes unitários cobrindo `shift` com múltiplos `segment_id` (`D07`), ausência de sinal no boundary (`R01`), fail-closed sem `continuity` (`D09`), cálculo líquido vs bruto para `1s/5s/15s/60s` (`R02`) e relatório de classificação dos 18 outcomes `5m/15m/30m/60m`.
- **Rollback (PROPOSTA):** reverter gerador de rótulos preservando dados brutos da `E20` (reprocessáveis) e o banco histórico original.

### E24 — Dataset versionado (`PENDENTE` | `PROPOSTA`)
- **Escopo:** integrar gravação de `feature_quality` (warmup/defaults de ML, ref. `20d2db3`, `D12`) ao Parquet; classificar origem Spot vs Futures dos arquivos históricos existentes em `dados/` e `features/` (`D13`, `NV10`); produzir dataset versionado imutável com manifesto (hash, período, mercado, `schema_version`, filtros de qualidade).
- **IDs relacionados:** `D12`, `D13`, `NV10`.
- **Dependências:** `E17`, `E22`, `E23`.
- **Critérios de aceite (PROPOSTA):** dataset imutável gerado a partir de dados Futures elegíveis, com manifesto verificável e histórico antigo isolado/quarentenado.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** teste equivalente a `test_feature_quality_columns.py` (`D12`), relatório de comparação amostral de preços dos dados históricos contra klines Spot/Futures (`NV10`) e validação automática do manifesto (SHA-256, mercado, `schema_version`).
- **Rollback (PROPOSTA):** invalidar versão do dataset no manifesto sem apagar dados brutos.

### E25 — Baselines (`PENDENTE` | `PROPOSTA`)
- **Escopo:** implementar e avaliar baselines simples e auditáveis (heurísticos/lineares/dummy/direcional ingênuo) sobre o dataset versionado da `E24`, com métricas líquidas de custos.
- **IDs relacionados:** pré-requisito metodológico para `E26`.
- **Dependências:** `E24`.
- **Critérios de aceite (PROPOSTA):** baselines reproduzíveis registrados com métricas líquidas e intervalos de confiança; servem como piso mínimo obrigatório para qualquer modelo ML.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** relatório reproduzível fixando seed, hash do dataset da `E24`, métricas fora da amostra (líquidas de custos) e teste de consistência verificando ausência de uso de colunas futuras.
- **Rollback (PROPOSTA):** manter apenas registro experimental (sem impacto no runtime).

### E26 — XGBoost × LightGBM com walk-forward, purge/embargo e teste fora da amostra (`PENDENTE` | `PROPOSTA`)
- **Escopo:** corrigir `ml/train_model.py` (`D05` leakage pré-split, `D06` purge/embargo ≥ horizonte, `D07` `shift` por segmento); revisar scripts indiretos (`scripts/analytics/feature_value_validator.py`, `hardened_feature_evaluator.py`, `NV09`); comparar **XGBoost × LightGBM** com validação **walk-forward**, **purge/embargo** e conjunto **fora da amostra (OOS)** intocado.
- **IDs relacionados:** `D05`, `D06`, `D07`, `NV09`.
- **Dependências:** `E24`, `E25`.
- **Critérios de aceite (PROPOSTA):** testes anti-leakage aprovados; avaliação OOS líquida de custos contra baselines da `E25`; nenhum modelo promovido automaticamente.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes unitários anti-leakage (imputação/seleção dentro do fold, `D05`), teste verificando separação ≥ horizonte no walk-forward (`D06`), teste de `shift` por `segment_id` (`D07`), relatório da revisão de `NV09` e comparativo OOS XGBoost × LightGBM vs baselines da `E25`.
- **Rollback (PROPOSTA):** manter `HYBRID_ENABLED=False` e preservar `xgb_model_latest.json` quarentenado.

### E27 — Calibração, resultado líquido, regimes e registro de modelos (`PENDENTE` | `PROPOSTA`)
- **Escopo:** calibração de probabilidades (fora da amostra), avaliação de resultado líquido por regime de mercado (volatilidade, liquidez, sessão) e registro formal de modelos (SHA-256, commit, dataset hash, features, `trained_on`, `valid_for_futures`, métricas e limites).
- **IDs relacionados:** governança do modelo (`D04`, `D13`).
- **Dependências:** `E26`.
- **Critérios de aceite (PROPOSTA):** modelo candidato calibrado, com desempenho líquido documentado por regime e metadados completos e imutáveis.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** tabela de métricas de calibração (ex.: Brier/ECE/log-loss OOS), quebra de resultado líquido por regime e teste de schema do registro de modelos (exigindo SHA-256, commit, dataset hash, `trained_on` e `valid_for_futures`).
- **Rollback (PROPOSTA):** rebaixar candidato no registro e manter sistema sem ML ativo.

### E28 — Inferência e confirmação determinística (`PENDENTE` | `PROPOSTA`)
- **Escopo:** camada de inferência versionada validando hash/metadados/eligibilidade (`valid_for_futures=True`, `ml_stale=False`, schema exato) combinada com regras de confirmação determinísticas (continuidade, frescor do book, limites de warmup).
- **IDs relacionados:** `D04`, `D14`.
- **Dependências:** `E16`, `E27`.
- **Critérios de aceite (PROPOSTA):** testes comprovam fail-closed em qualquer divergência de schema, hash, mercado ou elegibilidade; nenhuma dependência implícita de default fail-open.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes unitários cobrindo rejeição por hash inválido, `valid_for_futures=False`, `ml_stale=True`, feature ausente/`NaN`/`Inf`, warmup insuficiente e `AUDIT_ONLY` com `HYBRID_ENABLED=True`.
- **Rollback (PROPOSTA):** desligar flag de inferência / manter `HYBRID_ENABLED=False`.

### E29 — LLM governada (`PENDENTE` | `PROPOSTA`)
- **Escopo:** governança estrita da camada LLM (`AI_ENABLED`, orçamento/throttle, validação estruturada, timeouts, fallback explícito, zero influência sem elegibilidade de sinal/book/ML e trilha completa de auditoria).
- **IDs relacionados:** `D16`, `NV08`.
- **Dependências:** `E16`, `E28`.
- **Critérios de aceite (PROPOSTA):** LLM não recebe nem promove decisão com dado contaminado/stale; indisponibilidade ou timeout nunca gera sinal fabricado; custos/latência registrados.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** testes offline com LLM simulada validando bloqueio de `AUDIT_ONLY`/book inválido/`ml_stale`, timeout, resposta malformada, orçamento esgotado e ausência de efeito com `AI_ENABLED=False`.
- **Rollback (PROPOSTA):** `AI_ENABLED=False`.

### E30 — Shadow (`PENDENTE` | `PROPOSTA`)
- **Escopo:** execução em modo **shadow** (observação em tempo real sem ordens e sem impacto financeiro), comparando sinais/inferência/LLM em condições reais de latência e continuidade.
- **IDs relacionados:** validação integrada de `E14–E29`.
- **Dependências:** `E28`, `E29`.
- **Critérios de aceite (PROPOSTA):** período mínimo de shadow concluído com métricas de integridade, calibração, latência p50/p95/p99 e aderência aos gates fail-closed.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** relatório da janela shadow contendo volume de sinais, taxa de `AUDIT_ONLY`, p50/p95/p99, drift preliminar e confirmação de zero ordens enviadas.
- **Rollback (PROPOSTA):** `PAPER_SHADOW_ENABLED=False`.

### E31 — Paper trading e kill switch (`PENDENTE` | `PROPOSTA`)
- **Escopo:** validação prolongada de **paper trading** com custos/funding realistas, reconciliação local de `PaperLedger`, limites de perda diária/exposição e exercícios controlados de **kill switch** e recovery pós-crash.
- **IDs relacionados:** controles de `paper_trading/` (E11).
- **Dependências:** `E30`.
- **Critérios de aceite (PROPOSTA):** kill switch, limites de perda e recuperação fail-closed testados em cenários adversos; scorecard líquido consistente com shadow/OOS.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** registro de simulação de kill switch, restart pós-crash, perda diária no limite, lacuna em posição aberta e comparação do scorecard líquido com E27/E30.
- **Rollback (PROPOSTA):** acionar kill switch / desligar `PAPER_SHADOW_ENABLED=False`.

### E32 — Champion/challenger, drift e rollback (`PENDENTE` | `PROPOSTA`)
- **Escopo:** rotina de comparação **champion/challenger** em shadow, detecção de **drift** (features, calibração, taxa de sinais, regime) e procedimento testado de **rollback** rápido de modelo/versão.
- **IDs relacionados:** governança contínua pós-`E27`.
- **Dependências:** `E31`.
- **Critérios de aceite (PROPOSTA):** alerta automático de drift e rollback simulado em ambiente isolado com tempo de recuperação medido.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** teste offline injetando drift sintético (disparo de alerta) e simulação documentada de rollback champion↔challenger medindo tempo e integridade pós-reversão.
- **Rollback (PROPOSTA):** promover champion anterior estável ou desativar ML.

### E33 — Ferramentas opcionais com ganho medido (`PENDENTE` | `PROPOSTA`)
- **Escopo:** avaliação baseada em evidência de **ferramentas e otimizações opcionais** (ex.: `refactor/heatmap-buffers`, ferramentas de análise/CI adicionais, adoção de novas otimizações), que **não são obrigatórias** e **dependem de ganho medido** sem regressão. **Separadamente dessa decisão opcional**, sempre que o sistema depender da extensão nativa Rust/binário (`.pyd`), permanece **obrigatória** a validação necessária de Rust/binário/paridade (`NV01`, `R05`: `cargo fmt`, `cargo clippy`, `cargo test`, SHA do commit embutido no wheel e paridade Python × Rust) **antes** de depender desses componentes.
- **IDs relacionados:** `R05`, `D17`, `NV01`.
- **Dependências:** `E32` *(decisão do usuário pode antecipar a validação obrigatória de toolchain/binário/paridade Rust em ambiente isolado, independentemente das otimizações opcionais)*.
- **Critérios de aceite (PROPOSTA):** para otimizações opcionais, benchmark antes/depois (`p50/p95/p99`) demonstrando ganho líquido sem regressão; para validação Rust quando aplicável, `cargo fmt`, `cargo clippy`, `cargo test`, SHA no wheel e paridade Python × Rust aprovados contra o `.pyd` recém-compilado.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** para opcionais, relatório comparativo `p50/p95/p99` antes/depois justificando adoção ou descarte; para validação Rust obrigatória quando pertinente, saída limpa de `cargo fmt`/`clippy`/`test`, SHA do commit embutido no wheel e paridade aprovada contra o binário recém-compilado.
- **Rollback (PROPOSTA):** manter fallback Python ou versão anterior do wheel; descartar qualquer otimização opcional sem ganho comprovado.

### E34 — Produção gradual (`PENDENTE` | `PROPOSTA`)
- **Escopo:** entrada **gradual** em produção **somente após auditoria formal de segurança**, verificação completa do ambiente OCI, CI verde, varredura dedicada de segredos (`gitleaks`/`trufflehog` + revisão manual), confirmação do repositório remoto correto (`rust`) e **decisão explícita do usuário**.
- **IDs relacionados:** `R10`, `R05`, `D17`, `NV01–NV04`, `NV11`.
- **Dependências:** `E14–E33` + auditoria de segurança independente + autorização explícita do usuário.
- **Critérios de aceite (PROPOSTA):** checklist de segurança, segredos, risco, reconciliação, kill switch, OCI e CI 100% assinado e aprovado pelo usuário.
- **Evidência mínima / testes propostos (PROPOSTA — não existentes/não executados):** relatório de auditoria independente, saída da varredura dedicada de segredos (`gitleaks`/`trufflehog`), evidência do CI completo verde, inventário sanitizado do host OCI e autorização explícita assinada pelo usuário.
- **Rollback (PROPOSTA):** kill switch imediato, desligamento controlado do processo e preservação de logs/bancos para análise forense.
