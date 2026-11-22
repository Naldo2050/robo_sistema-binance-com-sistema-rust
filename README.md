# Robô Sistema Binance com Sistema Rust

Um bot para análise de dados de mercado da Binance com suporte a análise de IA.

## Arquitetura Geral

A arquitetura completa do Enhanced Market Bot – incluindo:

- fluxo do `main.py` até o `EnhancedMarketBot`,
- gerenciador de conexão (`RobustConnectionManager`),
- processamento de janelas (`window_processor` + `DataPipeline` + `FlowAnalyzer`),
- módulo de OrderBook (`OrderBookAnalyzer` + wrapper),
- camada de IA (quantitativa + generativa),
- EventBus, EventSaver e HealthMonitor,

está documentada em:

- [`docs/architecture.md`](docs/architecture.md)

Para operação do sistema e troubleshooting, veja também:

- [`docs/RUNBOOK.md`](docs/RUNBOOK.md)
- [`docs/troubleshooting.md`](docs/troubleshooting.md)

## Instalação

Recomenda-se o uso de um ambiente virtual (como `venv` ou `conda`).

```bash
# (Opcional) Criar e ativar um ambiente virtual
# python -m venv venv
# source venv/bin/activate  # Linux/macOS
# venv\Scripts\activate     # Windows

# Instalar dependências
pip install python-dotenv # ou pip install -r requirements.txt (se tiver)
pip install dashscope     # Para DashScope
pip install openai        # Para OpenAI (opcional)
# ... outras dependências ...

# Dependências de desenvolvimento (tests/linters)
pip install -r requirements-dev.txt
```

## Processamento em Rust

O `main.py` inicia o `EnhancedMarketBot`. O orquestrador recebe negociações via WebSocket, processa as janelas com o pipeline de dados e o analisador de fluxo e consulta o livro de ofertas da Binance Futures. Os resultados alimentam os eventos e a camada de IA.

A extensão em `rust/` acelera os cálculos de VWAP e distância média no livro de ofertas e agrupa por preço os trades do mapa de liquidez. O Python formata os resultados em `advanced_metrics.microstructure` e `liquidity_heatmap`, respectivamente. Quando a extensão está indisponível, o bot usa as implementações Python.

Após instalar as dependências Python, compile a extensão no mesmo ambiente virtual usado pelo robô. O build requer Python 3.11 ou superior e uma toolchain Rust estável disponível no `PATH`. [Instalação do Rust](https://rust-lang.org/tools/install/)

No Windows, a toolchain Rust MSVC usa as ferramentas C++ do Visual Studio. Para Rust GNU, inclua no `PATH` a pasta de binários do MinGW-w64 que contém `dlltool.exe` e `as.exe`.

Com o ambiente virtual em `.venv`, compile e verifique o import pelo PowerShell.

```powershell
$env:Path = "$env:USERPROFILE\.cargo\bin;$env:Path"
.\.venv\Scripts\python.exe -m pip install .\rust
.\.venv\Scripts\python.exe -c "import robo_sistema_binance_native; print(robo_sistema_binance_native.__file__)"
```

Em Linux ou macOS, ative o ambiente virtual e use `python -m pip install ./rust`. Após editar o código Rust, reinstale a extensão no mesmo ambiente. A imagem usada pelo Docker Compose já inclui a extensão ao executar `docker compose build`.

### Benchmark do mapa de liquidez

Com a extensão e as dependências de desenvolvimento instaladas, execute `python -m scripts.benchmarks.benchmark_market_window` a partir da raiz. O benchmark reproduz 1.500 trades sintéticos em três janelas e alterna o agrupamento Python e Rust sobre os mesmos dados. Ele mede os tempos de ingestão, do agrupamento, do livro de ofertas e do processamento das janelas. Os snapshots do livro usam dados locais e o benchmark compara o conteúdo de `liquidity_heatmap` em cada janela.

### Experimento local de preparação dos sinais

No checkout de teste, defina `WINDOW_SHARE_SIGNAL_DATA=1` para reaproveitar a preparação da janela entre os detectores de absorção e exaustão. O perfil dinâmico é reaproveitado após um cálculo bem-sucedido com os mesmos arrays, símbolo, ATR, CVD e volumes de whales. Cada detector mantém seus guards e seu tratamento de falhas.

Use a opção em replay offline. Para voltar ao caminho de referência no mesmo checkout, defina `WINDOW_SHARE_SIGNAL_DATA=0` ou remova a variável do processo. O padrão é o caminho de referência.

## MarketOrchestrator

O `MarketOrchestrator` é o componente principal que coordena todos os analisadores e processadores do sistema. Ele gerencia as conexões, processa os dados de mercado e coordena a análise entre diferentes componentes.

```python
from market_orchestrator import MarketOrchestrator

# Inicialização do orchestrador
orchestrator = MarketOrchestrator(config=config)
await orchestrator.start()
```

## OrderBookAnalyzer – Uso recomendado

O `OrderBookAnalyzer` é 100% assíncrono e deve ser usado assim:

```python
import asyncio
from orderbook_analyzer import OrderBookAnalyzer

async def main():
    async with OrderBookAnalyzer(symbol="BTCUSDT") as oba:
        event = await oba.analyze()
        if event["is_valid"]:
            print("Bid depth:", event["orderbook_data"]["bid_depth_usd"])
            print("Ask depth:", event["orderbook_data"]["ask_depth_usd"])
        else:
            print("Erro de orderbook:", event.get("erro"))

if __name__ == "__main__":
    asyncio.run(main())
```

## Testes focados em payload/LLM

Para validar mudanças no compressor/guardrail de payload sem depender do gate global de cobertura, execute:

```bash
./scripts/test_payload.sh
```

Esse comando roda apenas os testes de payload (compressor + guardrail) com cobertura restrita aos módulos relevantes e sem fail-under global.

No Windows (PowerShell), use:

```powershell
.\test_payload.ps1
```

### Métodos deprecated

Os métodos abaixo ainda existem apenas por compatibilidade, mas serão removidos futuramente:

- `analyze_order_book(...)`
- `analyzeOrderBook(...)`
- `analyze_orderbook(...)`

Use sempre:

```python
await oba.analyze(...)
```

em vez desses shims.

Isso garante que qualquer desenvolvedor que abra o repo entenda o caminho certo, e veja que os outros nomes são apenas legados.

## Evento de OrderBook – Contrato (Schema)

O evento retornado por `OrderBookAnalyzer.analyze(...)` e pelo
`orderbook_wrapper.fetch_orderbook_with_retry(...)` segue um contrato estável
em `schema_version = "2.1.0"`.

A descrição detalhada de todos os campos (incluindo `orderbook_data`,
`spread_metrics`, `advanced_metrics`, `health_stats`, etc.) está em:

- `orderbook_analyzer.py`
- `orderbook_core/event_factory.py`

### Guia de Operação do OrderBook

Para entender como chamar o `OrderBookAnalyzer`, usar o wrapper no bot e
monitorar o módulo via métricas, logs e Circuit Breaker, veja:

- [`docs/RUNBOOK.md`](docs/RUNBOOK.md)
