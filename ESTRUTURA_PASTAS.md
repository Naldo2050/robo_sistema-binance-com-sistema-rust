# Árvore de Pastas do Sistema

Projeto: **Robô Sistema Binance com Sistema Rust**  
Gerada em: **2026-12-10** | Última atualização: **26/12/2026**

## Como ler

- `pasta/ (N arq.)` = pasta com **N arquivos diretamente dentro** dela.
- Pastas marcadas com `[...]` são de runtime/geração e não foram detalhadas.
- Omitidos por serem ambientes/artefatos: `.git/`, `.venv/`, `.venv_old/`, `__pycache__/`, `.pytest_cache/`, `.ruff_cache/`, `coverage_html/`, `target/` (Rust), `node_modules/`.

## Árvore de diretórios

```text
robo_sistema.binance/
├── .agent/
│   └── rules/  (1 arq.)
├── .claude/  (2 arq.)
├── .github/  (3 arq.)
│   ├── agents/  (5 arq.)
│   └── workflows/  (3 arq.)
├── ai_runner/  (3 arq.)
├── analysis/
│   └── results/  (9 arq.)  [resultados gerados]
├── audit_live/  (5 arq.)
├── auto_fixer/  (11 arq.)
│   ├── feedback/  (1 arq.)
│   ├── monitor/  (4 arq.)
│   ├── output/  (1 arq.)  [saídas geradas]
│   ├── phase1_scanner/  (2 arq.)
│   ├── phase2_extractor/  (2 arq.)
│   ├── phase3_chunker/  (2 arq.)
│   ├── phase4_index/  (2 arq.)
│   ├── phase5_rag/  (4 arq.)
│   ├── phase6_analyzers/  (6 arq.)
│   ├── phase7_patcher/  (4 arq.)
│   └── phase8_reporter/  (2 arq.)
├── common/  (30 arq.)
├── config/  (8 arq.)
├── core/  (3 arq.)
├── dados/  (11 arq.)
│   ├── audit/
│   └── datasets/  [datasets de entrada]
├── data_pipeline/  (4 arq.)
│   ├── cache/  (3 arq.)
│   ├── fallback/  (2 arq.)
│   ├── metrics/  (3 arq.)
│   └── validation/  (3 arq.)
├── data_processing/  (9 arq.)
├── database/  (2 arq.)
├── diagnostic_files/  (1 arq.)
│   └── window_diagnostics/  (5 arq.)
├── diagnostics/  (12 arq.)
├── docs/  (18 arq.)
│   ├── audit/  (56 arq.)
│   └── quality/  (1 arq.)
├── events/  (7 arq.)
├── fallback_events/  (1 arq.)
├── features/  [features geradas (particionadas por data)]
├── fetchers/  (16 arq.)
├── flow_analyzer/  (18 arq.)
├── infrastructure/  (2 arq.)
│   ├── oci/  (4 arq.)
│   ├── systemd/
│   │   └── research-collectors/  (8 arq.)
│   └── terraform/  (1 arq.)
├── institutional/  (31 arq.)
├── legacy/  (8 arq.)
├── logs/  (7 arq.)  [logs de execução]
├── market_analysis/  (13 arq.)
├── market_orchestrator/  (8 arq.)
│   ├── ai/  (15 arq.)
│   │   └── payload_sections/  (7 arq.)
│   ├── analysis/  (2 arq.)
│   ├── connection/  (3 arq.)
│   ├── flow/  (5 arq.)
│   ├── orderbook/  (2 arq.)
│   ├── signals/  (2 arq.)
│   ├── utils/  (3 arq.)
│   └── windows/  (3 arq.)
├── memory/  (2 arq.)
├── ml/  (11 arq.)
│   └── models/  (7 arq.)
├── monitoring/  (10 arq.)
├── MQL5/  (1 arq.)
│   └── Indicators/  (1 arq.)
├── orderbook_analyzer/  (6 arq.)
│   └── config/  (2 arq.)
├── orderbook_core/  (12 arq.)
├── paper_trading/  (16 arq.)
│   └── adapters/  (3 arq.)
├── Regras/  (15 arq.)
│   └── Rastreando robos/  (2 arq.)
├── risk_management/  (3 arq.)
├── rust/  (3 arq.)
│   └── src/  (2 arq.)
├── scratch/  (49 arq.)
│   └── rust-window-review-20261122/  (21 arq.)  [material de revisão]
├── scripts/  (32 arq.)
│   ├── analytics/  (26 arq.)
│   ├── benchmarks/  (3 arq.)
│   ├── ci/  (2 arq.)
│   ├── continuity/  (1 arq.)
│   ├── debug/  (5 arq.)
│   ├── demos/  (3 arq.)
│   ├── diagnostics/  (98 arq.)
│   │   └── output/  (3 arq.)  [saídas geradas]
│   ├── fixes/  (6 arq.)
│   ├── maintenance/  (3 arq.)
│   ├── migration/  (15 arq.)
│   │   └── reports/  (1 arq.)
│   └── structure/  (6 arq.)
├── src_old/  (1 arq.)
│   ├── analysis/  (5 arq.)
│   ├── bridges/  (2 arq.)
│   ├── data/  (4 arq.)
│   ├── rules/  (2 arq.)
│   ├── services/  (3 arq.)
│   └── utils/  (3 arq.)
├── support_resistance/  (13 arq.)
├── tests/  (4 arq.)
│   ├── benchmark/  (1 arq.)
│   ├── e2e/  (13 arq.)
│   ├── events/  (14 arq.)
│   ├── fixtures/  (2 arq.)
│   │   ├── cftc_cot/  (3 arq.)
│   │   └── paper_trading/  (1 arq.)
│   ├── golden/  (8 arq.)
│   │   └── fixtures/  (6 arq.)  [fixtures fixas]
│   ├── helpers/  (10 arq.)
│   ├── integration/  (61 arq.)
│   │   └── paper_trading/  (5 arq.)
│   ├── legacy/  (8 arq.)
│   ├── payload/  (27 arq.)
│   └── unit/  (231 arq.)
│       ├── meta/  (6 arq.)
│       └── paper_trading/  (24 arq.)
├── tools/  (9 arq.)
├── trading/  (9 arq.)
└── utils/  (1 arq.)
```

**Total de pastas exibidas: 125**

## Resumo das pastas de primeiro nível

| Pasta | Descrição |
|-------|-----------|
| `.agent/` | Regras e configurações do agente de IA (.agent/rules). |
| `.claude/` | Configuração do assistente Claude. |
| `.github/` | CI/CD (workflows) e definições de agentes do GitHub. |
| `ai_runner/` | Executor da camada de IA (prompts, chamadas e respostas). |
| `analysis/` | Resultados de análises e auditorias. |
| `audit_live/` | Captura forense opt-in de dados ao vivo. |
| `auto_fixer/` | Pipeline de auto-correção em 8 fases (scanner → reporter). |
| `common/` | Utilitários compartilhados (formatação, compressão de payload, relatórios). |
| `config/` | Arquivos e carregadores de configuração do sistema. |
| `core/` | Núcleo do sistema e gerenciamento de estado. |
| `dados/` | Dados operacionais (eventos, trades demo/ensaio, cache FRED, SQLite). |
| `data_pipeline/` | Pipeline de dados: cache, fallback, métricas e validação. |
| `data_processing/` | Processamento, enriquecimento e validação de dados. |
| `database/` | Persistência em SQLite. |
| `diagnostic_files/` | Arquivos de diagnóstico de janelas de mercado. |
| `diagnostics/` | Ferramentas e rotinas de diagnóstico. |
| `docs/` | Documentação técnica, runbooks e auditorias. |
| `events/` | Sistema de eventos (barramento, persistência, memória, similaridade). |
| `fallback_events/` | Eventos de contingência/fallback. |
| `features/` | Feature store gerada em runtime (particionada por data). |
| `fetchers/` | Coletores de dados externos (FRED, contexto macro, VIX etc.). |
| `flow_analyzer/` | Análise de fluxo de ordens (CVD, absorção, exaustão). |
| `infrastructure/` | Infraestrutura: OCI, systemd e Terraform. |
| `institutional/` | Análise institucional (posicionamento, COT, whales). |
| `legacy/` | Código legado mantido para referência/compatibilidade. |
| `logs/` | Logs de execução gerados em runtime. |
| `market_analysis/` | Análise de mercado (níveis, correlações, perfil de volume). |
| `market_orchestrator/` | Orquestrador principal do bot (conexão, janelas, sinais, IA). |
| `memory/` | Memória de curto/longo prazo do sistema. |
| `ml/` | Machine learning e modelos treinados. |
| `monitoring/` | Monitoramento, saúde, tempo e métricas. |
| `MQL5/` | Indicadores para MetaTrader 5. |
| `orderbook_analyzer/` | Pacote do analisador de orderbook. |
| `orderbook_core/` | Núcleo do orderbook (eventos, fallback, cálculos). |
| `paper_trading/` | Simulação e shadow trading (paper trading). |
| `Regras/` | Regras de negócio e material de rastreamento de robôs. |
| `risk_management/` | Gestão de risco e dimensionamento de posição. |
| `rust/` | Extensão nativa em Rust (VWAP, distância no book, heatmap). |
| `scratch/` | Área de rascunhos e experimentos. |
| `scripts/` | Scripts utilitários (analytics, benchmarks, CI, migração etc.). |
| `src_old/` | Código-fonte arquivado (regime, macro, bridges). |
| `support_resistance/` | Detecção de suporte e resistência. |
| `tests/` | Suíte de testes (unit, integration, e2e, golden, payload). |
| `tools/` | Ferramentas auxiliares de desenvolvimento/operação. |
| `trading/` | Trading e execução (buffer, validação, alertas, exportação). |
| `utils/` | Utilitários diversos. |

## Observações

- A descrição detalhada de cada módulo e arquivo está em `ESTRUTURA_SISTEMA_COMPLETO.md`.
- A árvore acima reflete a estrutura física atual do repositório.

