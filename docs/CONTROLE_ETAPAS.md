# Controle de etapas

- E01 (referencia do projeto): APROVADA - commit 28ae5f5
- E02 (baseline): APROVADA com limitacoes
- E03 (mapa do fluxo real): APROVADA com limitacoes
- E04 (Spot x Futures): APROVADA com limitacoes
- E05 (Order Book): APROVADA com limitacoes
- E06 (tempo e precisao): APROVADA com limitacoes
- E07 (Feature Store e persistencia): APROVADA com limitacoes
- E08 (Outcome Tracker e rotulos): APROVADA com limitacoes
- E09 (features de Order Flow): APROVADA com limitacoes
- E10 (modelos e treinamento ML): APROVADA com limitacoes
- E11 (IA, decisao, risco e execucao): APROVADA com limitacoes
- E12 (Rust, observabilidade e CI): APROVADA com limitacoes
- E13 (consolidacao e prioridades): APROVADA COM LIMITACOES
- E14 a E34: PENDENTE

## Baseline E02
- unit: 3856 passed, 5 skipped, 1 xfailed
- payload: 387 passed
- events: 375 passed, 2 skipped
- golden: 24 passed
- ruff: 2917 apontamentos

## Pendencias
- confirmar gravacao real das features; o erro de metadata era do stub do teste (E07)
- cargo test falhou: dlltool.exe fora do PATH; .pyd possivelmente defasado (E12)
- gate incremental, mypy, formatacao, benchmark e integracao nao verificados (E12)
- ausencia de rede nos testes unit/payload/events nao comprovada
- 2917 apontamentos do ruff (E13)

## Pendencias da E03
- ML Spot invalido: motor retorna antes da inferencia com HYBRID_ENABLED=False; avaliar protecao caso habilitado (E11/E16)
- cadeia interna do WebSocket nao rastreada (E04/E05)
- flag do paper_trading/shadow nao identificada (E11)
- consumo de macro_context["quant_model"] nao comprovado (E10/E11)
- configuracao do servidor OCI nao verificada

## Pendencias da E04
- book de producao somente REST; nao ha book continuo (E05/E15)
- registros sem market_type, exchange e source_stream (E14)
- event_time e receive_time nao verificados (E06)
- macro_data_provider usa Spot; efeito na decisao nao verificado (E11/E14)
- clock_sync usa relogio Spot e time_manager usa Futures (E06)
- consumidores de prob_up: respeito ao ml_stale nao verificado (E10/E11/E16)
- liquidacoes em caminho /ws/ antigo: conferir documentacao (E06)
- cadeia WebSocket de trades ate a janela nao verificada (E06)
- dados historicos em disco: origem nao verificada (E07/E08)

## Pendencias da E05
- P1: _worker (orderbook_wrapper.py:647-662) pode gravar snapshot antigo; ref. 3eefd7a (E15)
- P1: sem rejeicao de offset negativo excessivo; ref. 57fccfc (E15)
- frequencia REST e horarios E/T/recebimento nao demonstrados (E06)
- book cruzado, vazio, NaN/Inf: tratamento nao verificado (E16)
- flow_imbalance calculado sobre snapshot: revisar nome (E09)

## Pendencias da E06
- Regra de borda inicial existe, mas difere de e0fad79; validar inicio e fim (E16)
- P2: flow_analyzer e event_saver usam relogio Spot; efeito nao verificado (E09/E16)
- ContinuityTracker marca warmup como AUDIT_ONLY; verificar todos os consumidores (E11)
- horario de recebimento e efeito de lacuna na janela nao demonstrados (E09)
- tickSize/stepSize nao encontrados nos modulos pesquisados (E13)
- silencio no stream de liquidacoes nao verificado (E18)

## Pendencias da E07
- Possivel duplicacao apos falha parcial em flush multi-data; reproduzir em teste (E17)
- Escrita Parquet sem troca atomica; possivel arquivo parcial (E17)
- Buffer pode crescer durante falha persistente de escrita (E17/E18)
- Idempotencia entre reinicios e concorrencia ainda requerem testes (E17)
- feature_quality de warmup ML nao encontrada nos Parquets examinados (E24)
- Origem Spot/Futures dos arquivos historicos nao comprovada pelas colunas (E08/E24)
- Verificar descarte silencioso no EventBus e impacto (E18)
- Testes gravam e leem Parquet real; erro de metadata era do stub golden

## Pendencias da E08
- P1: preprocessamento antes do split pode vazar informacao (E10/E26)
- P1: validacao temporal sem purge/embargo com rotulos futuros (E10/E26)
- P1: shift no treino sem separacao por segmento; testar lacunas (E10/E23)
- OutcomeTracker assume CLEAN/elegivel sem continuidade; verificar e testar (E16/E23)
- Outcomes e rotulos examinados sem custos/funding (E23)
- 15 de 18 outcomes sem window_uid; origem do mercado nao comprovada (E24)
- Ligacao do OutcomeTracker com outros caminhos de treino nao verificada (E10)
- Agendamento da avaliacao pode perder boundaries; reproduzir em teste (E23)

## Pendencias da E09
- P1: possivel inclusao de trades apos fechamento em CVD, baleias e setores; reproduzir (E16/E22)
- Fallback de metricas retorna zero em erro; verificar consumidores (E16)
- Matriz de formulas, unidades e consumidores incompleta (E22)
- Horario de recebimento e impacto das lacunas ainda nao totalmente comprovados (E16/E22)
- Paridade Rust atual nao comprovada; binario instalado pode estar defasado (E12)
- OFI, microprice e failed breakout: ausencia de equivalentes ainda requer confirmacao (E22)

## Pendencias da E10
- P1: com HYBRID_ENABLED=True, modelo invalido pode gerar probabilidade; reproduzir e bloquear (E16)
- Rastrear consumidores de prob_up e elegibilidade ate a decisao (E11)
- Criterios de prontidao das features divergem; testar impacto (E16/E22)
- Outros caminhos indiretos de treino nao totalmente verificados (E13/E26)
- Leakage, purge/embargo e shift entre segmentos: ver pendencias da E08

## Pendencias da E11
- Protecao de elegibilidade em todos os caminhos da IA nao demonstrada (E13/E16)
- Modelo invalido pode produzir probabilidade se camada hibrida for habilitada (E16)
- Varredura de segredos limitada; revisar antes de qualquer push (E13)
- Configuracao e operacao no OCI nao verificadas (E13/E34)
- Paper shadow tem gates de continuidade; protecao global nao comprovada (E16)

## Pendencias da E12
- cargo test --offline falhou em dlltool/CreateProcess; causa exata nao confirmada
- .pyd possivelmente defasado; commit compilado nao identificado
- Job exato do CI nao executado; unitarios passaram com outro comando
- Gate incremental, formatacao, mypy, cargo fmt, clippy, benchmark e integracao nao verificados
- Coleta e consumidores das metricas em producao nao totalmente confirmados
- Testes criaram arquivos ignorados na copia, inclusive rust/target/; nao apagar sem decisao


## Nota de acompanhamento atual (E13 — APROVADA COM LIMITAÇÕES)

- **E13 = `APROVADA COM LIMITAÇÕES`.**
- O **item 16** da conferencia das 68 pendencias (`consumidores de prob_up: respeito ao ml_stale nao verificado`) permanece **parcialmente coberto e aberto**; nao presumir inatividade global do modulo `D16` (`semantic_payload_builder_v3.py`) nem execucao reproduzida com `HYBRID_ENABLED=True` (`D04`).
- Todos os demais achados (`D01–D19`, `R01–R11`, `NV01–NV12`) mantem seus status individuais; o registro no backlog **nao significa correcao ou validacao**.
- As entradas historicas acima sao preservadas integralmente e **nenhuma pendencia foi encerrada por inferencia**.
- Para o acompanhamento atual (IDs `D01–D19`, `R01–R11`, `NV01–NV12`, prioridades propostas e fechamento primario), consulte `docs/BACKLOG_AUDITORIA.md`.
- Para o roteiro completo `E01–E34` (com `E14–E34` `PENDENTES` / `PROPOSTAS`), consulte `docs/ROTEIRO_IMPLANTACAO.md`.
- Referencias a etapas antigas (`E04–E13`) dentro das secoes historicas acima permanecem apenas como contexto de origem da descoberta; em caso de diferenca ou ambiguidade, vale a tabela atualizada em `docs/BACKLOG_AUDITORIA.md` (sem encerrar o item antecipadamente).
- Contagem exata verificada nesta revisao: **68 entradas** com marcador `- ` sob as secoes `## Pendencias*` deste arquivo.
- Bloqueios de seguranca e copia de auditoria (`F:\robo_e02_baseline`) preservados.
- **E14–E34 continuam `PENDENTES`. A aprovacao da E13 nao autoriza E14.**


## Registro E14.1 (em andamento)

- Backup pre-E14 concluido em `F:\backup_docs_pre_e14_20261227\` com SHA-256 verificado (ver `docs/BACKUPS.md`).
- Branch criada a partir de `main` (`28ae5f5`): `feat/e14-isolamento-futures`.
- Subetapa **E14.1** autorizada e implementada isoladamente (`common/provenance.py` e `tests/unit/test_provenance_contract.py`, sem importar em codigo existente).
- Pendencias abertas registradas na E14.1 (tambem em `docs/BACKLOG_AUDITORIA.md`):
  - fallbacks fixos `51.5`/`17.2` (`fetchers/macro_data_fetcher.py:119-120`) e exemplo `"45.0%"` (`common/ai_payload_integrator.py:81`);
  - comportamento de `safe_value` com ausencia (`fetchers/macro_data_provider.py:1047-1048`);
  - produtores fora da lista da `E14.4`;
  - rollback do SQLite sem perder registros novos (`E14.4`);
  - caminhos que possam contornar o gate da `E14.5`;
  - inventario limitado a URLs em alguns diretorios (nao cobre SDKs).
- **E14.2 e demais subetapas continuam `PENDENTES` / nao iniciadas.**


## Registro E14.1 / E14.2

- **E14.1:** `ENCERRADA` (commits locais `2bf9d59` e `a9379ee` na branch `feat/e14-isolamento-futures`; `44 passed`, `ruff` limpo).
- **E14.2:** `monitoring/clock_sync.py` ajustado para `https://fapi.binance.com/fapi/v1/time`, inicializacao segura da thread e `stop()` em `BOT_TEST_MODE`. **`D15` continua `ABERTO`** ate o fechamento previsto.
- Novas pendencias abertas para **`E16`**:
  - offset antigo sem expiracao em `ClockSync` (falhas apos a primeira sync mantem `_offset_sec` e `_is_synced=True`);
  - uso silencioso de horario local (`offset=0.0`) em `get_server_time_ms()` quando nao sincronizado.
- **E14.3 e demais subetapas continuam `PENDENTES` / nao iniciadas.**

## Registro E14.2 / E14.3

- **E14.2:** ENCERRADA COM LIMITAÇÃO — commits locais `8472be3` e `9a87d2b` (endpoint não testado em rede real).
- **E14.3:** CONCLUÍDA LOCALMENTE (COM AJUSTE) — fallback Binance Spot de dominância removido em `fetchers/macro_data_provider.py` (substituído por chamada única CoinGecko `/global` com lock por loop e rate limit). A correção de `TypeError` em `market_analysis/regime_detector.py` (`_analyze_dominance`) foi desfeita porque reativava `should_trade()` em `market_orchestrator.py:2275`.
- **Pendências registradas no backlog:**
  - `TypeError` em `_analyze_dominance()` (`ABERTO`, destino `E16`): regime descartado silenciosamente em `market_orchestrator/ai/ai_payload_builder.py:847-849`; correção desfeita porque reativava `should_trade()`;
  - `E16`: dado ausente vira `TRANSITION`/`NORMAL_VOL`/`risk_score=0.0`, sem distinção de neutro, inclusive no payload da LLM;
  - `E18`: falha da CoinGecko não é cacheada e pode gerar chamadas repetidas;
  - `0.0` fabricado em `fetchers/macro_data_fetcher.py:134-136`;
  - exemplo `"45.0%"` em `common/ai_payload_integrator.py:81`;
  - dominâncias fixas em `None` em `market_orchestrator/ai/ai_payload_builder.py:805-807`.

## Fechamento E14.3

- **E14.3:** `APROVADA COM LIMITAÇÕES`.
- **Testes isolados (`antes` vs `depois`):** `7 failed, 4499 passed, 7 skipped, 1 xfailed` → `7 failed, 4568 passed, 7 skipped, 2 xfailed` (**0 falhas novas**).
- **7 falhas antigas:** `test_endpoint_health_200_degraded`, `test_endpoint_health_200_saudavel`, `test_endpoint_health_503_unhealthy`, `test_endpoint_metrics_continua_disponivel`, `test_post_webhook_metodo_post_content_type_e_body`, `test_gw1_system_shape_real_end_to_end`, `test_gw4_system_missing_end_to_end`.
- **8 exclusões:** `tests/events/test_fallback_reconciler_consolidated_integration.py`, `tests/events/test_fallback_reconciliation_crash_matrix.py`, `tests/events/test_fallback_reconciliation_transactional.py`, `tests/events/test_fallback_reconciliation_transactional_h2.py`, `tests/unit/meta/test_gitignore.py`, `tests/unit/test_ai_enabled_gate.py`, `tests/unit/test_env_policy.py`, `tests/unit/test_events_import_isolation_inc5c3b.py`.
- **Limitações:** `tests/integration` não executada; CoinGecko `/global` e `fapi/v1/time` não testados em rede real; `TypeError` aberto na `E16`.
- **Pasta temporária:** `F:\TEMP_TESTES_E14_nao_editar\` removida (registrado em `docs/BACKUPS.md`).

## Pendências em investigação — E14.4

- Origens e produtores ainda não rastreados até a gravação (`ABERTO / EM INVESTIGAÇÃO`, `E14.4`).
- Necessidade de representar múltiplas fontes em um mesmo evento (`ABERTO / EM INVESTIGAÇÃO`, `E14.4`).
- Risco de migração automática sem backup — ainda não confirmado (`ABERTO / EM INVESTIGAÇÃO`, `E14.4`).
- Código literal e inventário completo de consultas SQL pendentes (`ABERTO / EM INVESTIGAÇÃO`, `E14.4`).
- Propagação de proveniência ao Parquet do `FeatureStore` ainda sem plano (`ABERTO / EM INVESTIGAÇÃO`, `E14.4`).
