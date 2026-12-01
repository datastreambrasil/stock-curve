---
inclusion: always
---

# Organização

```
contracts/                 quote.avsc — o contrato, fora dos dois projetos
  evolucoes/               duas v2 para o hands-on (uma passa, uma é recusada)
src/StockCurve.Contracts/  C# gerado do .avsc (make contracts) + Precos/Contrato
src/StockCurve.Producer/   publica em b3.quotes                    :5001
src/StockCurve.Consumer/   laço Consume -> aplica -> Commit         :5002
src/StockCurve.SchemaTool/ list / check / register / compat / tail
web/                       SPA que desenha a curva                  :5173
perf/                      carga do k6 e config do Toxiproxy
```

Fluxo: `Producer → b3.quotes (3 partições, chave = ticker) → Consumer →
QuoteStore (memória) → GET /tickers, /quotes/{ticker} → SPA`.
Falha de desserialização desvia para `b3.quotes.dlq`.

## Padrões

- **Camada anticorrupção.** Produtor e consumidor têm modelo interno próprio
  (`Quote`, um `record`) e traduzem para `b3.contracts.Quote` só no limite. O
  tipo gerado pelo avrogen não circula dentro do domínio.
- O contexto dos dois Dockerfiles é a **raiz do repo**, porque ambos compilam
  `StockCurve.Contracts`.
- Comentário de código explica **por que**, não o que — vários trechos são lidos
  em sala direto do editor.
