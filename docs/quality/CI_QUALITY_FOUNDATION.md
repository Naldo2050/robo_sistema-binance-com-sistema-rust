# Fundação de CI e Qualidade (Etapa 1)

Este documento registra apenas o escopo de infraestrutura de CI/qualidade.
Não altera estratégia, trading, payload, Rust nem dívida funcional existente.

## Workflows e deploy

- `ci.yml` continua responsável por pushes em `main`, `develop` e `refactor/*`, e por pull requests para `main`.
- `tests.yml` cobre pushes em `master` (cobertura exclusiva) e pull requests para `main`, `master` e `develop`.
- Em pull requests para `main`, o benchmark roda somente no `ci.yml`; nos demais eventos cobertos por `tests.yml` ele continua rodando lá.
- Os jobs obrigatórios do deploy gate permanecem com os mesmos nomes:
  `lint`, `test-unit`, `test-integration` e `test-all-with-coverage`.
- `deploy_oci.yml` e `scripts/ci/validate_deploy_gate.py` não foram alterados.

## Ruff, formatter e Mypy

- `pyproject.toml` é a fonte única das regras do Ruff; a configuração residual de Black foi removida.
- `scripts/ci/check_diff_ruff.py` mantém o gate incremental e herda `pyproject.toml` quando `--select`/`--ignore` não são passados.
- O gate bloqueante do job `lint` é o Ruff incremental. Ruff Formatter (`ruff format --check .`) é oficial, mas permanece informativo com `continue-on-error: true` porque o baseline local encontrou 869 arquivos a reformatar.
- Mypy executa no escopo já configurado em `mypy.ini`, também de forma informativa com `continue-on-error: true` (697 erros no baseline local).
- Os steps informativos usam `if: ${{ !cancelled() }}` para ainda coletar resultados após uma falha bloqueante do Ruff, sem mascarar a falha do job.

## Cobertura

- Gate efetivo atual: **10%** (`pytest.ini`, workflows, `.coveragerc` e `scripts/run_tests_with_coverage.sh`).
- Meta futura: **65%**, apenas documental e não bloqueante nesta etapa.
- A execução local da suíte completa mediu 60,99%, mas teve 48 falhas; esse valor não é um baseline estável para ratchet.
- Proposta para etapa futura (não implementada): após a suíte ficar verde, elevar o gate de forma gradual e incremental.
- Relatórios HTML são gerados em `coverage_html/`, alinhado ao `.coveragerc` e aos uploads dos workflows.
- O template legado `scripts/setup_test_environment.sh` também foi alinhado ao gate 10 em `fail_under`; seus caminhos antigos permanecem dívida separada.
- `scripts/run_tests_with_coverage.sh` ainda contém caminhos antigos de testes; a correção fica como dívida separada.

## Fora do escopo desta etapa

As falhas do baseline (testes, Ruff, Mypy, `cargo test`/ambiente Rust) não foram corrigidas.
`cargo test`, benchmark manual, novos gates, Pyright/Black/Vulture/deptry/pip-audit e PRs funcionais ficam para etapas posteriores.
Os workflows editados foram validados apenas localmente; não houve execução no GitHub Actions.
