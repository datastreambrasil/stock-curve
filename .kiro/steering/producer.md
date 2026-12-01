---
inclusion: fileMatch
fileMatchPattern: ["src/StockCurve.Producer/**/*.cs"]
---

# O produtor

Referência viva: #[[file:src/StockCurve.Producer/QuoteProducer.cs]]

- **Idempotente** (`EnableIdempotence`), com a chave da mensagem = **ticker**.
  É a chave que decide partição e, portanto, ordem por papel. Trocar a chave
  quebra a ordenação que o consumidor assume.
- **`tradedAt` é gerado dentro do lock e é estritamente crescente por papel.**
  Sem isso, sob carga do k6, duas cotações do mesmo ticker caíam no mesmo
  microssegundo (81 em 20.000 medidas) e o consumidor — que deduplica por
  `ticker + tradedAt` — descartava a segunda em silêncio. Microssegundo é a
  resolução do contrato; guardar mais precisão no gerador não adianta.
- Endpoints: `POST /quotes` (papel aleatório), `POST /quotes/{ticker}`,
  `POST /quotes/poison` (bytes que não são Avro, com a chave `PETR4`, para cair
  na mesma partição das cotações da PETR4).
