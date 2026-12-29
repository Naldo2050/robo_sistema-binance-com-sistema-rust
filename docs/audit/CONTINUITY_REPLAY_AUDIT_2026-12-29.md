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

## 7. Revisão do PR #1 (antes de qualquer merge ou ativação)

Revisão solicitada em 2026-12-29, sem merge, sem instalação do workflow e sem
alteração da branch base.

### 7.1 Base, head e diff

| campo | valor (API `GET /repos/.../pulls/1`) |
| --- | --- |
| base | `feat/e14-isolamento-futures` @ `7b58af08cd2e018220149d873bea8ed0f1612a19` |
| head | `arena/7ca48dbd-robo-sistema-binance-com-siste` @ `906b1e0931c24e72c6ef625023aa6c181112a461` |
| commits | 1 |
| arquivos | 6 (todos `added`) |
| linhas | `+1964 / -0` |
| estado | `mergeable=true`, `mergeable_state=clean` |

`base.sha` continua exatamente `7b58af0` — a base **não** mudou e o head contém a base
como ancestral (`git merge-base --is-ancestor` → verdadeiro).

### 7.2 Por que a interface mostra ~+33257/−1633 e o relatório diz 6/+1964

Não é divergência de conteúdo: são **bases diferentes**.

```
$ git diff --shortstat origin/feat/e14-isolamento-futures HEAD
 6 files changed, 1964 insertions(+)                    # diff do PR (three-dot vs base)
$ git diff --shortstat origin/main origin/feat/e14-isolamento-futures
 141 files changed, 31293 insertions(+), 1633 deletions(-)
$ git diff --shortstat origin/main HEAD
 147 files changed, 33257 insertions(+), 1633 deletions(-)
```

`31293 + 1964 = 33257` e as `1633` deleções são exatamente as de `main..feat`: o número
grande é o diff **contra `main`** (branch padrão), não contra a base declarada do PR.
Ou seja, a tela estava comparando `main...arena/...` (ou o PR foi aberto numa visão com
base `main`), enquanto a API e `gh pr diff 1` mostram 6 arquivos porque a base real é
`feat/e14-isolamento-futures`. `gh pr diff 1 --name-only` lista exatamente os 6 arquivos
novos desta entrega. Nenhum arquivo do trabalho L2 da base aparece no diff do PR.

### 7.3 Revisão de segurança do `prepare_replay_artifacts.py`

Falhas encontradas e corrigidas nesta revisão:

| # | falha (versão anterior) | impacto | correção |
| --- | --- | --- | --- |
| S1 | `zip`/`tar` extraídos sem limite de tamanho descompactado, número de membros ou razão de compressão | zip bomb / exaustão de disco no runner | `ArchiveLimits` + `--max-archive-bytes` (512 MiB), `--max-extracted-bytes` (2 GiB), `--max-single-file-bytes` (1 GiB), `--max-members` (200), `--max-compression-ratio` (200) |
| S2 | download via `shutil.copyfileobj` sem teto | resposta enorme consumia o disco | streaming com corte em `--max-archive-bytes` + checagem de `Content-Length` |
| S3 | redirecionamentos não validados | redirect para esquema inesperado | checagem do *final URL* (`geturl()`) restrita a `http`/`https`; `ValueError`/`HTTPError` mapeados para erro claro |
| S4 | entradas de zip com bit de symlink não eram inspecionadas | link simbólico dentro do workdir | rejeição por `external_attr` (`S_IFLNK`) |
| S5 | tar só bloqueava devices/symlink/hardlink; FIFO passava | membro especial criado no destino | rejeita `isfifo()` e qualquer tipo que não seja arquivo/diretório |
| S6 | membros absolutos não eram checados em ZIP (só `..`) | escrita fora do destino | `_ensure_inside` cobre `..`, path absoluto e `C:\...` |
| S7 | arquivo compactado corrompido estourava `BadZipFile`/`TarError` como traceback | falha opaca no CI | rc 3 com mensagem "invalido ou corrompido" |
| S8 | validação JSONL usava `read_text()` (captura inteira em RAM) | OOM em captura de centenas de MB | leitura linha a linha (1ª/última linha + contagem), com teste AST que proíbe `read_text`/`read` nessas funções |
| S9 | manifesto remoto e metadados sem teto de tamanho | JSON gigante em memória | limite de 8 MiB para metadados e `--max-single-file-bytes` para manifesto |
| S10 | janela entre hash e parse | arquivo alterado após o hash | re-`stat` após validação estrutural (rc 3 se o tamanho mudou) |

Confirmado como já correto: hash/`size` verificados **antes** do parse; manifesto com
schema, caminhos relativos e `sha256` de 64 hex; nenhuma função escreve captura
(`test_prepare_script_never_writes_artifacts`).

Verificação manual complementar (fora do pytest):

```
tar com "../escape.txt"  -> rc=3  BLOQUEADO: membro suspeito no tar: '../escape.txt'
zip com "/etc/evil.txt"  -> rc=3  BLOQUEADO: membro suspeito no zip: '/etc/evil.txt'
arquivos escapados em /tmp: []  (nenhum)
```

Cobertura nova: 19 casos (`--max-members`, `--max-extracted-bytes`,
`--max-compression-ratio`, symlink em zip, symlink/FIFO/char em tar, membro grande,
arquivo corrompido, limite de arquivo local, valores inválidos de limite,
`Content-Length` declarado, corte no streaming sem `Content-Length`, redirect para
`file://`, teto de metadados, streaming de JSONL). Total do arquivo: **51 passed**.

### 7.4 Limitações reais do GitHub Actions (confirmadas)

Estado do repositório verificado via API: `default_branch=main`, repositório público,
workflows registrados = `CI`, `Deploy to OCI`, `Tests` (o template **não** está
registrado), e `.github/workflows/` nas branches `feat/...` e `arena/...` contém apenas
esses três.

Regras que valem para este job:

* `workflow_dispatch` só é disparável se o workflow existir na **branch padrão**;
* `schedule` só roda na **branch padrão**, no **último commit dela**, com cron em UTC,
  intervalo mínimo de 5 min, atraso/descarte sob carga e desativação automática após
  60 dias sem atividade em repositório público;
* portanto copiar o arquivo para uma branch de feature **não habilita** nem dispatch nem
  schedule — e, mesmo com o YAML em `main`, o schedule executaria o código de `main`,
  que hoje não tem `scripts/continuity/*` nem o teste A/B.

A correção da nota anterior ("instalação via `git mv` e nada mais") está registrada no
cabeçalho do template e em `docs/continuity/REPLAY_ARTIFACTS.md` §3.1. Nada foi
instalado neste PR.

### 7.5 Fonte real de artefatos sem segredos

O template não usa `secrets` (garantido por teste). Configuração possível, sem inventar
fonte: (A) URL https de `.tar.gz`/`.zip` + manifesto (público ou URL assinada de curta
duração); (B) diretório montado em runner **self-hosted**; (C) storage privado com
credencial exigiria `secrets` — **não implementado** e não solicitado. Em runner
GitHub-hosted não existe mount, então a opção B não se aplica lá.

### 7.6 Riscos residuais (aceitos, documentados)

| id | risco | mitigação atual |
| --- | --- | --- |
| R7 | manifesto obtido por URL: se a fonte do manifesto for comprometida, os hashes também são | fixar o manifesto em commit/variável (recomendado nas docs); URL remota é conveniência |
| R8 | sem autenticação para storage privado | fora de escopo; exigiria `secrets` |
| R9 | arquivos extras no pacote são extraídos (bounded pelos limites) e ficam no `--workdir` | workdir é temporário e fora do repositório |
| R10 | colisão de nomes/case no zip sobrepõe membros | irrelevante para os 4 caminhos verificados por hash |
| R11 | `vars` de repositório não são criptografadas | não são usadas como credencial aqui |
| R12 | job em `ubuntu-latest` usa `requirements.txt` completo (instalação lenta, ~mais superfície) | aceitável; pode ser reduzido depois com um requirements mínimo do replay |

## 8. Segunda revisão do PR #1 (rede, autenticidade, TOCTOU, colisões, extração, cleanup)

Segunda rodada de revisão pedida em 2026-12-29, ainda sem merge, sem deploy e sem
instalar o workflow. Commit desta rodada: ver `git log -1` do branch
`arena/7ca48dbd-robo-sistema-binance-com-siste`.

> **Nota de honestidade:** os testes abaixo foram escritos pelo mesmo autor da
> implementação. Eles comprovam regressão e comportamento esperado, **não** substituem
> revisão de segurança independente.

### 8.1 Rede: redirect por hop, HTTP e SSRF (S11–S14)

| # | achado | correção | teste |
| --- | --- | --- | --- |
| S11 | só a URL final era validada; hops intermediários não | handler de redirect próprio valida **cada** hop (esquema + destino), máximo 3, e revalida `response.geturl()` | `test_redirect_to_other_private_host_blocked`, `test_redirect_loop_fails_cleanly`, `test_redirect_same_host_allowed` |
| S12 | `http://` aceito sem discussão de risco | **HTTP negado por padrão**; `--allow-insecure-http` explícito, com racional MITM documentado | `test_https_is_required_by_default` |
| S13 | nenhuma proteção SSRF | IP literal/resolvido bloqueado se loopback/privado/link-local/multicast/reservado (inclui `169.254.169.254`, `::1`) | `test_private_and_link_local_hosts_blocked_ssrf`, `test_public_literal_ip_is_allowed_by_policy` |
| S14 | `--allow-private-host` liberava qualquer host | libera **só** a origem configurada e redirects para o mesmo host | `test_private_host_override_only_covers_initial_host` |

Limitação residual (L1): sem pinagem de IP; DNS rebinding entre checagem e conexão não é
impedido.

### 8.2 Autenticidade do manifesto (S15)

Manifesto e pacote da mesma origem **não autenticam nada**. Agora:

* `--manifest-sha256` / `CONTINUITY_REPLAY_MANIFEST_SHA256` verifica o hash do
  **manifesto** antes do parse;
* manifesto **remoto sem pin** → rc 2 (não prossegue);
* pin divergente → rc 3; o valor é ecoado no relatório (`manifest_sha256`).

Testes: `test_remote_manifest_without_pin_is_blocked`,
`test_remote_manifest_with_wrong_pin_is_rejected`,
`test_remote_manifest_with_correct_pin_is_accepted`,
`test_local_manifest_wrong_pin_is_rejected`, `test_manifest_sha256_flag_validates_format`.

### 8.3 TOCTOU (S16)

* hash e validação estrutural agora usam o **mesmo descritor** (`open` → hash →
  `seek(0)` → parse);
* `fstat` antes/depois compara tamanho e `mtime_ns` do mesmo inode → rc 3 se mudou;
* **o que não é impedido**: substituição do caminho **após** a verificação (o `pytest`
  reabre `CONTINUITY_*`). Mitigação é de permissões do workdir, não do script. A versão
  anterior falava em "re-stat após parse" como se isso detectasse troca concorrente de
  caminho — a documentação foi corrigida e o código passou a usar descritor único.

### 8.4 Colisões e caminhos duplicados em ZIP/TAR (S17)

Normalização antes de comparar: `NFC` → `\\`→`/` → remove `./` e `/` final → *casefold*.
Agora **rejeita** (rc 3, em vez de assumir irrelevante): nome repetido, `A.txt` vs
`a.txt`, `dir\\f` vs `dir/f`, `./a.txt` vs `a.txt`, NFC vs NFD, e conflito
arquivo-vs-diretório (`a` e `a/b`). Os `path` do manifesto seguem as mesmas regras.

Testes: `test_zip_collisions_rejected` (6 casos parametrizados),
`test_tar_duplicate_member_rejected`, `test_tar_file_vs_dir_conflict_rejected`,
`test_member_key_normalization`.

### 8.5 Limites na extração real (S18–S19)

| # | achado | correção | teste |
| --- | --- | --- | --- |
| S18 | limites só sobre tamanhos **declarados** no cabeçalho | orçamento **efetivo** por chunk escrito + comparação declarado-vs-escrito por membro (cabeçalho mentiroso aborta e remove parcial) | `test_bounded_copy_enforces_actual_bytes`, `test_bounded_copy_rejects_declared_size_mismatch`, `test_zip_expanded_size_limit` |
| S19 | formatos comprimidos não tratados explicitamente | `.tar.bz2`/`.tar.xz`/`.7z`/`.rar` → rc 4 com lista de formatos aceitos; entradas comprimidas dentro de zip passam pelo orçamento efetivo | `test_unsupported_compressed_format_is_explicit` |

### 8.6 Cleanup e comportamento em falha (S20–S21)

| # | achado | correção | teste |
| --- | --- | --- | --- |
| S20 | download parcial permanecia em disco | gravação em `.part` + `os.replace`; qualquer exceção remove `.part` e destino | `test_partial_download_is_removed` |
| S21 | extração bem-sucedida ficava em disco mesmo quando a verificação falhava | extração em `run_XXXX/`; falha em qualquer etapa (limite, colisão, manifesto, hash) remove o diretório | `test_extraction_failure_cleans_staged_dir`, `test_verification_failure_cleans_staged_artifacts` |

Em sucesso os artefatos ficam no `--workdir` (o pytest os consome); o runner descarta
`$RUNNER_TEMP` ao final. Também passou a ser rejeitado artefato que seja **link
simbólico** (`test_symlinked_artifact_rejected`).

### 8.7 Suite desta rodada

```
$ pytest tests/unit/test_continuity_replay_artifacts.py -q --no-cov
  83 passed
$ pytest tests/integration/test_continuity_replay_ab.py -q --no-cov
  1 passed, 2 skipped   (BLOQUEADOS: sem artefatos reais)
$ ruff check scripts/continuity tests/unit/test_continuity_replay_artifacts.py
  All checks passed
$ mypy scripts/continuity/prepare_replay_artifacts.py scripts/continuity/verify_replay_run.py
  Success: no issues found
```

### 8.8 Limitações residuais desta rodada

| id | limitação | consequência |
| --- | --- | --- |
| L1 | DNS rebinding entre checagem e conexão | SSRF mitigado, não eliminado |
| L2 | sem autenticação para storage privado | exigiria `secrets` (fora de escopo) |
| L3 | caminho pode ser trocado após a verificação | mitigável apenas por permissões do workdir |
| L4 | URL assinada expira | não serve para recorrência |
| L5 | `.tar.bz2`/`.tar.xz` não suportados | rc 4 explícito |
| L6 | validação JSONL é amostral (1ª/última linha + contagem) | corrupção no meio só aparece no harness |
| L7 | nenhum artefato real obtido | todas as proteções foram exercitadas apenas com fixtures sintéticas |
| L8 | testes escritos pelo mesmo autor | não são evidência independente |

## 9. Estado dos 5 pontos da revisão local (commit base `0c8ff8b`)

Revisão local apontou 5 itens sobre o commit `28a1ce3`. Estado verificado em `0c8ff8b`,
sem adicionar funcionalidade:

| # | ponto | estado em `0c8ff8b` | ação |
| --- | --- | --- | --- |
| 1 | fallback de extração em Python < 3.11.4 | **não se aplica**: a reescrita de extração da rodada 2 não usa `extractall()`; cada membro é validado e escrito manualmente (`_write_member` + `zf.open`/`tf.extractfile`), sem `filter=` nem fallback `TypeError` | nenhuma |
| 2 | symlink em diretório intermediário escapando da raiz em `--source` local | **falha confirmada**: `resolve_artifact_paths` só concatenava `root/path`; só o componente final era checado | **corrigido**: containment por `Path.resolve()` contra a raiz resolvida, rc 3 "fora da raiz" |
| 3 | prazo total de download | **falha confirmada**: `timeout=120` é por operação de socket; slow-drip sem limite total | **corrigido**: `DOWNLOAD_TOTAL_TIMEOUT_SECONDS = 300`, checado por leitura com `read1` |
| 4 | Actions fixadas por tag no template | risco de supply chain, **não** falha funcional; consistente com os workflows existentes do repositório (`checkout@v4`, `setup-python@v5`, `upload-artifact@v4`); template não instalado → sem efeito em runtime | documentado; pin por SHA fica como decisão futura |
| 5 | escaping no `source "$REPLAY_ENV_FILE"` | **não é falha confirmada**: o arquivo é gerado pelo próprio script, uma linha por variável, com `shlex.quote()` em todos os valores; é criado em `$RUNNER_TEMP` pelo mesmo job e falha de geração já impede o passo seguinte | documentado; alternativa (`--print-env json` + `$GITHUB_ENV`) não adotada para não ampliar escopo |

Testes adicionados para os dois itens corrigidos (5 casos):

* `test_symlinked_intermediate_directory_escapes_root_is_rejected`
* `test_obs_root_with_symlinked_component_is_rejected`
* `test_symlink_inside_root_is_still_allowed` (comportamento anterior preservado)
* `test_download_total_deadline_enforced` (slow-drip 1 byte/50 ms, prazo 1 s via monkeypatch; falha < 10 s e sem parcial)

Suite: `87 passed` no arquivo de tooling; `ruff`/`mypy` limpos. Sem merge, sem deploy e
sem instalação do workflow.

