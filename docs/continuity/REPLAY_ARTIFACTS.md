# Artefatos externos dos replays A/B (T18)

Status: **BLOQUEADO por ausência de fonte real** — o pipeline dedicado está
implementado e testado, mas nunca executou sobre os artefatos históricos porque
eles não existem neste repositório nem em uma fonte configurada.

## 1. O que o teste exige

`tests/integration/test_continuity_replay_ab.py` (Fase 8, T18) depende de quatro
artefatos **não versionados**:

| chave | caminho relativo | variável de ambiente |
| --- | --- | --- |
| harness | `harness/obs_runner.py` | `CONTINUITY_REPLAY_HARNESS` |
| captura A (live sem reconexão) | `backup_previous_observation/live/raw/messages.jsonl` | `CONTINUITY_REPLAY_CAPTURE_A` |
| captura B (live com reconexão) | `live/raw/messages.jsonl` | `CONTINUITY_REPLAY_CAPTURE_B` |
| metadados da reconexão B | `live/metrics/reconnect_metadata.json` | `CONTINUITY_REPLAY_META_B` |

`CONTINUITY_OBS_ROOT` define a raiz; os overrides individuais têm precedência.
Sem os artefatos o teste executa `pytest.skip("BLOQUEADO: ...")` — comportamento
correto para a suíte geral, inadequado para um job que precisa *provar* o replay.

As asserções são ancoradas na captura de **2026-12-12** (16 janelas / 13 janelas,
lacuna de 11 `agg_id` / 51 trades / 2308 ms, `close_ms=1797172680000`, etc.).
Uma nova captura live **não substitui** a fixture sem recalibração explícita —
e recalibrar asserções para "fazer passar" está fora de escopo.

### Estado verificado neste repositório

```
$ python -m pytest tests/integration/test_continuity_replay_ab.py -v --no-cov
tests/...::test_t18_replay_a_no_reconnect_regression_free SKIPPED (BLOQUEADO ...)
tests/...::test_t18_replay_b1_vs_b2_deterministic_end_to_end SKIPPED (BLOQUEADO ...)
tests/...::test_t18_compare_replays_flags_ordering_epoch_divergence PASSED
1 passed, 2 skipped
```

`ESTRUTURA_SISTEMA_COMPLETO.md` (§ Segregação Experimental L2, pendências) já
registra a ausência dos artefatos.

## 2. Pipeline dedicado

```
CONTINUITY_REPLAY_SOURCE ─┐
CONTINUITY_REPLAY_MANIFEST┼─► scripts/continuity/prepare_replay_artifacts.py
                          │      (stage + presença + sha256 + tamanho + estrutura)
                          │                 │
                          │                 ├─ rc 0 → exporta CONTINUITY_* → pytest
                          │                 ├─ rc 2 → BLOQUEADO (ausente/nao configurado)
                          │                 └─ rc 3 → integridade violada
                          │
                          └─► pytest tests/integration/test_continuity_replay_ab.py
                                   └─► scripts/continuity/verify_replay_run.py
                                          (0 skips exigidos no JUnit)
```

Workflow: `docs/continuity/workflows/continuity-replay.yml` (job `replay-ab`).

> **Instalação pendente:** o arquivo está versionado em `docs/continuity/workflows/`
> porque o token da automação que abriu o PR não tem a permissão `workflows` do
> GitHub App (push em `.github/workflows/` é rejeitado). Para ativar:
> `git mv docs/continuity/workflows/continuity-replay.yml .github/workflows/continuity-replay.yml`.
> O job é opt-in: mesmo instalado, fica `skipped` até `CONTINUITY_REPLAY_ENABLED=true`.

### Fonte configurável

`CONTINUITY_REPLAY_SOURCE` aceita:

* diretório local/montado com o layout da tabela acima;
* arquivo `.zip`, `.tar`, `.tar.gz`, `.tgz` com esses caminhos (aceita um único
  diretório raiz dentro do arquivo);
* URL `https://` de um desses arquivos compactados.

Não há geração, síntese ou "download fictício": o script só materializa o que a
fonte fornece e aborta se o hash não bater.

### Integridade (manifesto pinado)

`CONTINUITY_REPLAY_MANIFEST` (arquivo ou URL) deve conter:

```json
{
  "schema": "continuity-replay-manifest/v1",
  "fixture": "OBS_RECONNECT_20261212",
  "artifacts": {
    "harness":   {"path": "harness/obs_runner.py", "sha256": "<64 hex>", "size": 12345},
    "capture_a": {"path": "backup_previous_observation/live/raw/messages.jsonl",
                  "sha256": "<64 hex>", "min_lines": 1000},
    "capture_b": {"path": "live/raw/messages.jsonl", "sha256": "<64 hex>"},
    "meta_b":    {"path": "live/metrics/reconnect_metadata.json", "sha256": "<64 hex>"}
  }
}
```

Regras aplicadas antes de qualquer `pytest`:

1. manifesto existe, é JSON com `schema` correto e contém **os quatro** artefatos;
2. cada `sha256` é hexadecimal de 64 caracteres; `path` é relativo (sem `/home/...`, sem `..`);
3. cada arquivo existe, tem o `size` declarado (quando informado) e **sha256 igual** ao pinado;
4. capturas A/B são JSONL não vazio, com primeira e última linha sendo objetos JSON,
   e respeitam `min_lines` quando declarado;
5. metadados B são objeto JSON não vazio.

Gerar o manifesto **uma única vez** a partir do arquivo morto original:

```bash
python scripts/continuity/prepare_replay_artifacts.py \
  --obs-root /caminho/do/arquivo/morto \
  --write-manifest continuity_replay_manifest.json
```

O arquivo gerado usa caminhos relativos (portável) e deve ser então fixado
(commit em `docs/continuity/manifests/` ou variável de repositório). Recalcular o
manifesto a partir do download anularia a verificação de proveniência.

### Códigos de saída

| rc | significado |
| --- | --- |
| 0 | artefatos presentes e íntegros; `CONTINUITY_*` exportáveis |
| 2 | fonte/artefato/manifesto ausente (requisito obrigatório não atendido) |
| 3 | integridade violada (hash, tamanho, estrutura, schema do manifesto) |
| 4 | erro de uso (argumento inválido, URL sem extensão de arquivo compactado) |

### Anti-falso-verde

`verify_replay_run.py` lê o `--junitxml` do job e **falha** se houver qualquer
`skipped`. Sem isso, um job de replay passaria "verde" com os dois testes A/B
BLOQUEADOS — exatamente o falso positivo que esta entrega evita.

## 3. Como habilitar

1. arquivar o diretório de observação original em storage acessível ao runner
   (diretório montado, bucket privado com URL assinada, artefato de release);
2. gerar e fixar o manifesto (`--write-manifest`, ver acima);
3. configurar variáveis de repositório:

   | variável | exemplo |
   | --- | --- |
   | `CONTINUITY_REPLAY_ENABLED` | `true` |
   | `CONTINUITY_REPLAY_SOURCE` | `https://.../obs_reconnect_20261212.tar.gz` ou `/mnt/continuity/obs_reconnect_20261212` |
   | `CONTINUITY_REPLAY_MANIFEST` | `https://.../continuity_replay_manifest.json` ou `docs/continuity/manifests/obs_reconnect_20261212.json` |

4. disparar `workflow_dispatch` (input `require_artifacts=true` por padrão).

Enquanto `CONTINUITY_REPLAY_ENABLED` não for `true`, o workflow **não executa**
(fica `skipped`), mantendo o estado honesto: não há evidência de replay.

## 4. Limitações conhecidas

* Nenhum artefato real foi obtido; o caminho `https` foi exercitado apenas contra
  um servidor HTTP loopback em teste unitário, nunca contra a fonte real.
* O manifesto real ainda não existe (será criado no passo 2 acima).
* O workflow não foi executado no GitHub Actions nesta entrega; apenas validado
  por parse YAML + testes de wiring (`tests/unit/test_continuity_replay_artifacts.py`).
* O workflow ainda **não está instalado** em `.github/workflows/` (permissão
  `workflows` ausente no token da automação); instalação manual no cabeçalho do arquivo.
* O harness `obs_runner.py` continua fora do repositório; o job não o recria.
* O job usa `requirements.txt` completo (o teste importa `pandas`, `pyarrow`,
  `ml.generate_dataset`, `paper_trading.*`).

## 5. Critérios para considerar desbloqueado

* manifesto pinado disponível e versionado (ou em variável de repositório);
* job `replay-ab` verde com `tests=3, skipped=0` no JUnit;
* relatório `replay_artifacts.json` anexado ao run com os quatro `sha256`;
* smoke live de 2026-12-12 reproduzido com os mesmos números de janelas/lacuna.
