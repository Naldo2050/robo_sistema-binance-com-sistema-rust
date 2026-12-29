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
> GitHub App (push em `.github/workflows/` é rejeitado). O job é opt-in: fica `skipped`
> até `CONTINUITY_REPLAY_ENABLED=true`. **Atenção:** copiar o arquivo para uma branch de
> feature não habilita nada — `workflow_dispatch` e `schedule` exigem o workflow na
> branch padrão (ver §3.1).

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

### Limites de recursos (zip bomb / exaustão de disco)

| opção | default | o que limita de fato |
| --- | --- | --- |
| `--max-archive-bytes` | 512 MiB | arquivo compactado lido/baixado: `Content-Length` declarado **e** bytes efetivamente recebidos |
| `--max-extracted-bytes` | 2 GiB | orçamento **efetivo** de bytes escritos durante a extração (contador por chunk), não só a soma declarada |
| `--max-single-file-bytes` | 1 GiB | um artefato/membro |
| `--max-members` | 200 | quantidade de membros no pacote |
| `--max-compression-ratio` | 200 | razão descompactado/compactado (zip bomb) |

Há **duas** camadas na extração: (a) checagem declarada — membros, soma de tamanhos e
razão; (b) checagem efetiva — cada membro é copiado em blocos com orçamento restante, e
o total escrito é comparado ao tamanho declarado do membro. Se o cabeçalho mentir, a
escrita é abortada e o arquivo parcial é removido.

### Rede: redirects, HTTP e SSRF

* **HTTP é negado por padrão** (`--allow-insecure-http` / `CONTINUITY_REPLAY_ALLOW_INSECURE_HTTP`).
  Racional: HTTPS protege o transporte; com HTTP, um MITM pode servir outro pacote
  (o `sha256` dos artefatos ainda barra o conteúdo errado, mas o **manifesto** também é
  um alvo — por isso o pin do manifesto é obrigatório quando ele vem por URL).
* **Cada hop** de redirecionamento é validado (esquema + destino), não apenas a URL
  final; máximo de **3** redirecionamentos; a URL efetiva é revalidada ao abrir a resposta.
* **SSRF:** hosts cujo IP (literal ou resolvido) seja loopback, privado, link-local,
  multicast, reservado ou `0.0.0.0` são bloqueados — inclusive `169.254.169.254`
  (metadados de nuvem) e `::1`.
* `--allow-private-host` libera **somente a origem configurada** e redirects para o
  **mesmo host**; um redirect para outro host privado continua bloqueado.
* **Prazo total de download:** 300 s (`DOWNLOAD_TOTAL_TIMEOUT_SECONDS`), checado a cada
  leitura. O `timeout` de socket é por operação, então um servidor *slow-drip* poderia
  manter a transferência aberta indefinidamente sem esse prazo; a leitura usa `read1`
  para que o limite seja verificado durante o recebimento, não só no fim.
* **Limitação residual:** não existe pinagem de IP. Entre a resolução/checagem e a
  conexão TCP o DNS pode mudar (*DNS rebinding*); mitigação prática é usar HTTPS com
  host de confiança e, em runner self-hosted, restringir egress por firewall.

### Autenticidade do manifesto (pin obrigatório para fonte remota)

Baixar manifesto e pacote **da mesma origem não autentica nada**: quem controla a
origem troca os dois. O vínculo de confiança é o `sha256` do **manifesto**:

```bash
# uma vez, a partir do arquivo morto confiável
python scripts/continuity/prepare_replay_artifacts.py \
  --obs-root /arquivo/morto --write-manifest continuity_replay_manifest.json
sha256sum continuity_replay_manifest.json      # fixe este valor

# no CI/execução
export CONTINUITY_REPLAY_MANIFEST_SHA256=<sha256 do manifesto>
export CONTINUITY_REPLAY_MANIFEST=https://host/manifest.json
```

Regras aplicadas: manifesto **remoto sem pin** → rc 2 (não prossegue); pin divergente →
rc 3. O pin deve vir de fonte confiável: commit no repositório, variável de repositório
ou configuração do operador — nunca "recalcular" no próprio job.

### Colisões e caminhos duplicados em ZIP/TAR

Cada membro passa por normalização **antes** da extração:
`NFC` → `\\` vira `/` → remove `./` inicial e `/` final → *casefold*. Depois:

* chave duplicada → rejeitado (inclui `dup.txt` duas vezes, `A.txt` vs `a.txt`,
  `dir\\f` vs `dir/f`, `./a.txt` vs `a.txt`, NFC vs NFD);
* conflito arquivo-vs-diretório (`a` e `a/b`) → rejeitado;
* o mesmo vale para os `path` do manifesto.

Motivo: o comportamento depende do sistema de arquivos do runner (case-insensitive no
macOS/Windows, normalização Unicode no APFS), então colisão é **rejeitada**, não
"presumida irrelevante".

### Fonte local: links em diretórios intermediários

Quando a fonte é um diretório (`--source` ou `--obs-root`), cada `path` do manifesto é
resolvido e precisa continuar **dentro** da raiz; um link em componente intermediário
(ex.: `live -> /fora`) faz o script abortar com rc 3. O componente final continua
sujeito à rejeição de symlink feita na verificação dos artefatos.

### TOCTOU: o que é detectado e o que não é

* O `sha256` e a validação estrutural usam o **mesmo descritor** (`open` → hash →
  `seek(0)` → parse). Não há reabertura por caminho entre as duas etapas.
* `fstat` antes/depois detecta alteração de **tamanho/mtime** do mesmo inode durante a
  leitura → rc 3.
* **Não impede** que o caminho seja substituído por outro arquivo **depois** da
  verificação: o `pytest` reabre o caminho (`CONTINUITY_*`) e leria o novo arquivo.
  Isso é uma fronteira de permissões do sistema de arquivos, não do script. Mitigação:
  `--workdir` em diretório privado do runner (`$RUNNER_TEMP`), sem outros processos
  escrevendo ali; em cenário hostil, montar o pacote em read-only.

### Extração: formatos e membros especiais

* Formatos aceitos: `.zip`, `.tar`, `.tar.gz`, `.tgz`. `.tar.bz2`/`.tar.xz`/`.7z`/`.rar`
  → rc 4 com a lista de aceitos (compressed formats não suportados de propósito).
* Rejeitados: membros absolutos (`/etc/x`, `C:x`), com `..`, NUL no nome, symlink em
  zip (`external_attr`), symlink/hardlink/device/FIFO em tar, tipos não regulares.
* Entradas comprimidas dentro de zip (deflate/bzip2/lzma) são aceitas, mas sempre
  passam pelo orçamento efetivo de bytes e pela conferência declarado-vs-escrito.

### Cleanup em falha

* download usa `<arquivo>.part` + `os.replace`; em qualquer exceção o `.part` e o
  destino incompleto são removidos;
* extração acontece em `run_XXXX/` dentro do `--workdir`; em qualquer falha (limite,
  colisão, hash, manifesto, pin) o diretório `run_XXXX/` é removido — inclusive quando
  a falha ocorre na verificação posterior à extração;
* manifesto remoto é lido em diretório temporário e apagado em seguida;
* em **sucesso** os artefatos permanecem no `--workdir` (o pytest precisa deles depois);
  o runner descarta `$RUNNER_TEMP` ao final do job.

### Validação antes do uso (ordem)

1. política de rede (origem) → download → política por hop;
2. extração com rejeição de membros/colisões e orçamento efetivo;
3. manifesto + **pin** (`--manifest-sha256`) e schema/entradas;
4. presença dos quatro artefatos, `size` declarado e `sha256` **pinado**;
5. estrutura (JSONL em *streaming*, metadados ≤ 8 MiB) e `fstat` final.

### Sobre a evidência de teste

Os testes de `tests/unit/test_continuity_replay_artifacts.py` foram escritos **pelo
mesmo autor da implementação** — são verificação de regressão, **não** revisão
independente. Uma revisão de segurança independente (terceiro) continua pendente antes
de ligar o job em produção.

### Limitações residuais

| id | limitação | consequência |
| --- | --- | --- |
| L1 | DNS rebinding entre checagem e conexão | SSRF mitigado, não eliminado |
| L2 | sem autenticação em storage privado | exigiria `secrets` (fora de escopo) |
| L3 | troca do caminho após verificação | só mitigável por permissões do workdir |
| L4 | URL assinada expira | não serve para recorrência sem automação |
| L5 | `.tar.bz2`/`.tar.xz` não suportados | erro explícito; converter para `.tar.gz` |
| L6 | verificação estrutural é amostral (1ª/última linha) | linha corrompida no meio só falha no harness |
| L7 | ainda sem artefatos reais | nenhuma dessas proteções foi exercitada contra a fixture real |
| L9 | prazo total de 300 s é constante de código (sem CLI) | ajuste exige edição/env futuro; valor atual é conservador |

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

## 3.1 Limitações reais do GitHub Actions (`workflow_dispatch` e `schedule`)

Verificado no repositório: branch padrão é **`main`**, repositório **público**, e os
workflows registrados são apenas `CI`, `Deploy to OCI` e `Tests`
(`GET /repos/.../actions/workflows`). O template **não está registrado**.

Regras que impedem "só copiar o arquivo e rodar":

* **`workflow_dispatch`** — o workflow precisa existir na **branch padrão** para ser
  disparável (UI/API); sem isso o workflow não aparece e a API responde "not found".
  Existe o contorno de um primeiro run registrado via outro evento, mas é gambiarra e
  não é o que este PR propõe.
* **`schedule`** — só roda na **branch padrão**, sempre no **último commit da padrão**;
  cron em UTC por padrão, intervalo mínimo de 5 min, atrasos sob carga (topo da hora,
  podendo até descartar runs enfileirados), desabilitado automaticamente após 60 dias
  sem atividade em repositório público (`disabled_inactivity`) e desabilitado em forks.
* **Consequência para este repositório:** enquanto o workflow estiver só em
  `feat/e14-isolamento-futures` (ou só em `docs/continuity/workflows/`), **nem dispatch
  nem schedule** acontecem. E, mesmo que o YAML chegue em `main`, o schedule executa o
  **código de `main`** — que ainda não contém `scripts/continuity/*` nem
  `tests/integration/test_continuity_replay_ab.py`. Ou seja: o agendamento só passa a
  fazer sentido depois que o trabalho desta linha chegar à branch padrão.
* Enquanto isso, a única forma de exercitar o job seria `workflow_dispatch` a partir da
  branch padrão apontando para outra ref — o que exige o arquivo já na padrão.

Nada disso foi alterado neste PR: o arquivo continua como template, sem instalação.

## 3.2 Fonte real sem segredos

O job, como está, **não usa `secrets`** (verificado por teste:

`test_replay_workflow_has_no_secrets_or_personal_paths`). Três formas de configurar uma
fonte real, em ordem de simplicidade:

| opção | como | autenticação |
| --- | --- | --- |
| A. URL https de um `.tar.gz`/`.zip` | `CONTINUITY_REPLAY_SOURCE=https://.../obs_reconnect_20261212.tar.gz` + `CONTINUITY_REPLAY_MANIFEST=https://.../manifest.json` | nenhuma (objeto público ou URL assinada de curta duração) |
| B. runner self-hosted com diretório montado | `CONTINUITY_REPLAY_SOURCE=/mnt/continuity/obs_reconnect_20261212` | nenhuma (acesso vem do mount) |
| C. storage privado com credencial | exigiria `secrets` no workflow | **não implementado** — fora do escopo desta entrega |

Observações honestas:

* em runner GitHub-hosted **não existe** diretório montado; a opção B só vale em runner
  self-hosted;
* URL assinada (opção A) é um valor que **expira**; não é credencial permanente e não é
  adequada para `vars` de longa duração — prefira B para recorrência;
* nenhuma fonte real foi criada, apontada ou inventada aqui;
* o manifesto precisa ser **pinado** (commit ou variável), nunca recalculado no job.

## 4. Limitações conhecidas

* Nenhum artefato real foi obtido; o caminho `https` foi exercitado apenas contra
  um servidor HTTP loopback em teste unitário, nunca contra a fonte real.
* O manifesto real ainda não existe (será criado no passo 2 acima).
* O workflow não foi executado no GitHub Actions nesta entrega; apenas validado
  por parse YAML + testes de wiring (`tests/unit/test_continuity_replay_artifacts.py`).
* O workflow ainda **não está instalado** em `.github/workflows/` (permissão
  `workflows` ausente no token da automação) e, pela seção 3.1, só passa a ser
  disparável quando o arquivo (e os scripts/testes que ele chama) estiverem na branch
  padrão `main`.
* O caminho `http`/`https` foi exercitado apenas contra servidor loopback local
  (incluindo limite de download e redirecionamento recusado); não houve download real.
* O harness `obs_runner.py` continua fora do repositório; o job não o recria.
* O job usa `requirements.txt` completo (o teste importa `pandas`, `pyarrow`,
  `ml.generate_dataset`, `paper_trading.*`).

## 5. Critérios para considerar desbloqueado

* manifesto pinado disponível e versionado (ou em variável de repositório);
* job `replay-ab` verde com `tests=3, skipped=0` no JUnit;
* relatório `replay_artifacts.json` anexado ao run com os quatro `sha256`;
* smoke live de 2026-12-12 reproduzido com os mesmos números de janelas/lacuna.
