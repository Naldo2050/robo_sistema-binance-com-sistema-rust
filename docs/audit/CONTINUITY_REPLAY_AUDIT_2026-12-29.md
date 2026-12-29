# Auditoria — testes de continuidade/replay (T18) e CI

Data: 2026-12-29
Base obrigatória: branch `feat/e14-isolamento-futures`, commit `7b58af0`
Escopo: auditoria de `tests/integration/test_continuity_replay_ab.py`, workflows de
CI, execução dos testes relevantes e revisão estática da segregação `l2_experimental`.

Restrições respeitadas: sem capturas fabricadas, sem enfraquecimento de asserções,
sem relaxamento de timeouts/limites, sem alteração de módulos L2, sem
`ESTRUTURA_SISTEMA_COMPLETO.md`, sem merge/deploy, sem credenciais de produção.

## 1. Achados na inspeção

### 1.1 `tests/integration/test_continuity_replay_ab.py`

| teste | dependência externa | comportamento atual |
| --- | --- | --- |
| `test_t18_replay_a_no_reconnect_regression_free` | `harness/obs_runner.py` + captura A | `pytest.skip` BLOQUEADO se ausente |
| `test_t18_replay_b1_vs_b2_deterministic_end_to_end` | harness + captura B + `reconnect_metadata.json` | `pytest.skip` BLOQUEADO se ausente |
| `test_t18_compare_replays_flags_ordering_epoch_divergence` | nenhuma | executável, hermético |

Observações:

* resolução de caminhos via `CONTINUITY_OBS_ROOT` e overrides
  `CONTINUITY_REPLAY_{HARNESS,CAPTURE_A,CAPTURE_B,META_B}`; o default do teste é
  `<tempdir>/opencode/obs_reconnect_20261212` — caminho de máquina pessoal, inútil
  em CI (não assumido em nenhum ponto desta entrega);
* asserções ancoradas na fixture de 2026-12-12 (16 janelas, 13 janelas, 11 `agg_id`,
  51 trades, 2308 ms, `close_ms=1797172680000`, `closed_ts_ms=1797172651548`);
* o skip é a decisão correta na suíte geral, mas **falso-verde** se um job dedicado
  apenas chamar `pytest` — tratado no item 3.

### 1.2 Workflows

`ci.yml` (jobs `lint`, `test-unit`, `benchmark`, `test-rust`, `test-integration`,
`test-all-with-coverage`) e `tests.yml` (job `test-all`) **não têm** job de
replay/continuity e não definem nenhuma variável `CONTINUITY_*`. Portanto:

* `test-integration` executa o arquivo T18 e o resultado são 2 skips + 1 passed;
* nenhum pipeline detecta se os artefatos desapareceram ou se a captura foi trocada.

## 2. Testes executados

Ambiente: Python 3.11.2 (venv temporária fora do repositório), dependências de
`requirements.txt` + `requirements-dev.txt`, `pytest 9.2.0`, `pytest-timeout`,
`pytest-asyncio`, `pytest-cov`. Comandos rodados com `--no-cov -p no:cacheprovider`;
nenhum timeout ou limite foi alterado.

| comando | resultado |
| --- | --- |
| `pytest tests/integration/test_continuity_replay_ab.py -v` | **1 passed, 2 skipped** (0,48 s) — skips BLOQUEADO por artefatos ausentes, conforme esperado |
| `pytest tests/unit/test_trade_buffer_integrity.py -v` | **35 passed** (12,89 s) |
| `pytest tests/integration/test_trade_buffer_optimization.py -v` | **4 passed** (2,38 s) |
| `pytest tests/benchmark/test_forced_liquidation_benchmark.py -v` | **1 passed** (1,67 s) |
| idem, com `-s` | `p50=19.71 µs`, `p95=31.36 µs`, `p99=51.64 µs` (limite 500 µs) |
| `pytest tests/unit/test_l2_hardening.py tests/integration/test_l2_ab_isolation.py tests/integration/test_l2_e2e_window_pipeline.py` | **12 passed** (3,39 s) |
| `pytest tests/unit/test_continuity_replay_artifacts.py` (novo) | **32 passed** (0,76 s) |
| `ruff check scripts/continuity tests/unit/test_continuity_replay_artifacts.py` | All checks passed |
| `ruff format --check` (arquivos novos) | formatados; `compare_replays.py` já estava fora do formato (dívida pré-existente, gate é `continue-on-error`) |

### 2.1 Trade buffer (`test_trade_buffer_integrity.py`)

Não reproduziu falha. As 8 falhas iniciais na primeira execução eram
`ModuleNotFoundError` (`aiohttp`, depois `yfinance`) por dependências ausentes no
ambiente — não por defeito do teste. Com `requirements.txt` instalado: 35/35 verdes.
Nenhum ajuste de teste foi necessário.

### 2.2 Benchmark p99 (`test_forced_liquidation_benchmark.py`)

Não reproduziu falha: `p99 = 51.64 µs` contra limite de `500 µs` (margem ~9,7×).
O relato histórico de `p99 > 500 µs` não se sustenta neste ambiente. Hipóteses
plausíveis para o relato anterior (não verificadas, nenhuma delas justifica relaxar
o limite): runner compartilhado com contenção de CPU, `pytest-cov` ativo durante a
medição (o workflow `benchmark` usa `--no-cov`, o `tests.yml` não), e modo de
coleta de lixo/`asyncio` do interpretador. Recomendação: manter `--no-cov` e
registrar CPU/`p99` no log do job (não implementado aqui para não ampliar escopo).

## 3. Entrega: job dedicado de replay

### 3.1 Arquivos novos

| arquivo | função |
| --- | --- |
| `scripts/continuity/prepare_replay_artifacts.py` | resolve fonte configurável (diretório, `.zip`/`.tar(.gz)`/`.tgz`, URL `https` de arquivo compactado), valida presença + `sha256` + tamanho + estrutura (JSONL/JSON) contra manifesto pinado, exporta `CONTINUITY_*`; rc 0/2/3/4 |
| `scripts/continuity/verify_replay_run.py` | lê o JUnit do job e falha com qualquer `skipped` (impede falso-verde quando os A/B ficam BLOQUEADOS) |
| `docs/continuity/workflows/continuity-replay.yml` | job `replay-ab` opt-in (`CONTINUITY_REPLAY_ENABLED`/`workflow_dispatch`): preflight → pytest → verificação de skip → evidências. Versionado como template porque o token da automação não tem permissão `workflows` para escrever em `.github/workflows/`; instalação manual documentada no cabeçalho |
| `tests/unit/test_continuity_replay_artifacts.py` | 32 testes do tooling (fonte ausente, hash/tamanho/estrutura, manifesto inválido, tar/zip/HTTP loopback, JUnit com skip, wiring do workflow, guarda anti-fabricação) |
| `docs/continuity/REPLAY_ARTIFACTS.md` | operação: fonte, manifesto, códigos de saída, habilitação, limitações, critérios de desbloqueio |

### 3.2 Por que não é "download fictício"

* o script **não cria** `messages.jsonl`/`reconnect_metadata.json`; um teste AST
  (`test_prepare_script_never_writes_artifacts`) falha se alguém adicionar escrita
  de artefato (só `_download`, `run` (relatório) e `write_manifest_from_paths`
  podem escrever);
* sem manifesto com `sha256`, o script recusa rodar (rc 2) — não existe caminho
  "aceitar qualquer coisa";
* divergência de hash aborta com mensagem explícita de que recalibrar asserções é
  proibido;
* nenhum artefato real foi obtido; o job fica `skipped` até existir fonte real.

### 3.3 Não alterado

* `tests/integration/test_continuity_replay_ab.py` — intocado (asserções preservadas);
* `ci.yml`/`tests.yml` — intocados (o job novo é adicional e opt-in);
* módulos L2 (`orderbook_core/*`, `market_orchestrator/*`) — intocados;
* `ESTRUTURA_SISTEMA_COMPLETO.md` — intocado; trecho sugerido no PR.

## 4. Revisão estática da segregação `l2_experimental`

Caminho auditado (leitura apenas):

```
l2_runtime.get_metrics_payload() → annotate_l2_payload() →
window_processor (close) → flow_metrics/macro_context/final_features (só se elegível)
                          → signal["l2_microstructure"] | signal["l2_experimental"]
→ market_orchestrator._process_signals (reclassifica; pop l2_microstructure)
→ signal_processor (macro)
→ payload_builder_compact (reclassifica; nunca expõe microprice/ofi quando inelegível)
```

Pontos confirmados:

* `CONTINUOUS_L2=False` em `market_orchestrator/capabilities.py`;
  `ENABLE_CONTINUOUS_L2` default `False` em `config/settings.py`;
* `orderbook_core/l2_contract.py:42-127` classifica em `DISABLED` /
  `EXPERIMENTAL_NON_ELIGIBLE` / `DECISION_ELIGIBLE` e exige `enabled=True`,
  capability dinâmica `True`, `is_synchronized=True`, `fresh_for_decision=True`,
  `unavailable_reason` ausente e `diagnostic_only != True`;
* `window_processor.py:1088-1104,1260-1266` só publica `l2_microstructure` em
  `flow_metrics`/`macro_context`/`final_features` com `l2_decision_eligible=True`;
* `market_orchestrator.py:2757-2775` remove `l2_microstructure` do sinal e usa
  `segregate_l2_diagnostic` quando inelegível;
* `payload_builder_compact.py:776-880` reclassifica sempre; na inelegibilidade
  expõe somente `l2_eligible=False`, `l2_class`, `l2_unavail` (preferindo
  `unavailable_reason` e depois `eligibility_reason` preservado, ex.
  `CAPABILITY_CONTINUOUS_L2_FALSE`);
* consumidores de decisão (`flow_analyzer/core.py:1179-1198`,
  `flow_analyzer/absorption.py:416`, `institutional/market_structure.py:266`)
  exigem `l2_decision_eligible is True` **e** `continuous_l2_capability_enabled()`;
* fora de `orderbook_core/`, nenhum consumidor lê `l2_experimental` além dos quatro
  pontos acima; `FeatureStore`, dataset, ledger, `signal_adapter`, `export_signals`
  não o consomem.

Riscos observados (nenhum exige mudança de código nesta tarefa):

| id | severidade | descrição | evidência |
| --- | --- | --- | --- |
| R1 | baixa (latente) | `experimental_ofi_t10_5s` (numérico, `allow_experimental=True`) viaja dentro de `l2_experimental` até o sinal persistido; hoje só diagnóstico, mas um consumidor futuro que itere o dict pode tratá-lo como feature | `windows/window_processor.py:1003-1012`, `:1448-1449` |
| R2 | baixa | precedência de motivo diverge: `classify_l2_payload` devolve `L2_DIAGNOSTIC_ONLY` quando `diagnostic_only=True`, enquanto `segregate_l2_diagnostic` preserva o motivo original no payload; o builder lê o campo do payload (correto), mas consumidores do contrato veem outro motivo | `orderbook_core/l2_contract.py:82-88,158-177`, `ai/payload_builder_compact.py:791-803` |
| R3 | baixa (latente) | elegibilidade é lida dinamicamente (`continuous_l2_capability_enabled()`); se a capability mudar em runtime, cópias já propagadas (`macro_context`, `flow_metrics`, features da janela) não são invalidadas — o payload da IA reclassifica, o Parquet não | `orderbook_core/l2_contract.py:32-39` |
| R4 | média (observabilidade) | falha na obtenção do snapshot L2 é engolida em `except Exception: logging.debug`; se ocorrer antes da atribuição, o sinal chega sem `l2_*` e o payload não emite `l2_eligible=False` (sem status explícito) | `windows/window_processor.py:982-1015` |
| R5 | baixa (latente) | com `CONTINUOUS_L2=True`, o orquestrador pode gravar `l2_microstructure` em um sinal que já carrega `l2_experimental` de estágio anterior (dois estados contraditórios no mesmo dict; a IA usa `l2_microstructure` por precedência) | `market_orchestrator/market_orchestrator.py:2766-2775`, `payload_builder_compact.py:778-782` |
| R6 | baixa | `signal["l2_decision_eligible"]` só é escrito quando existe snapshot `dict`; consumidores devem usar default `False` (verificado nos consumidores atuais) | `windows/window_processor.py:1444-1449` |

## 5. Limitações desta entrega

* sem fonte real de artefatos: nenhum replay histórico executou; job `replay-ab`
  fica `skipped` (opt-in) até configuração;
* caminho `https` exercitado apenas contra loopback em teste unitário;
* manifesto real inexistente (procedimento em `docs/continuity/REPLAY_ARTIFACTS.md`);
* workflow não executado no GitHub Actions — validação por parse YAML + testes de
  wiring apenas; e não instalado em `.github/workflows/` por falta de permissão
  `workflows` no token da automação (instalação = `git mv` documentado);
* suite completa com cobertura não executada (custo/tempo); subset relevante coberto.

## 6. Próximos passos

1. arquivar o diretório de observação de 2026-12-12 em storage acessível ao runner;
2. gerar o manifesto com `--write-manifest` e fixá-lo;
3. definir `CONTINUITY_REPLAY_{ENABLED,SOURCE,MANIFEST}` e disparar o workflow;
4. investigar R4 (status L2 explícito em caso de exceção) e R5 antes de ligar
   `CONTINUOUS_L2` em qualquer ambiente.
