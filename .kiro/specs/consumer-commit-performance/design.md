# Design — tirar o commit de dentro do laço

## As duas chaves

O Confluent.Kafka separa **guardar** o offset de **commitar** o offset. São dois
booleanos independentes, e é a combinação que importa:

| `EnableAutoCommit` / `EnableAutoOffsetStore` | O que acontece | Veredito |
|---|---|---|
| `true` / `true` | o offset é guardado **na entrega** e commitado por timer | o default do pacote, e **perde** no crash |
| `false` / — | você chama `Commit(result)` por registro | seguro e lento — é o de hoje |
| **`true` / `false`** | você chama `StoreOffset()` depois do efeito; o timer commita | **o alvo** |
| `false` / `false` | `StoreOffset()` + um `Commit()` sem argumento quando quiser | controle total, mais código |

Defaults medidos no XML do pacote 2.16.0: `EnableAutoCommit = true`,
`EnableAutoOffsetStore = true`, `AutoCommitIntervalMs = 5000`.

A primeira linha é o que você ganha "de graça" se não configurar nada — e é
exatamente a que perde mensagem, porque o offset do registro é guardado quando
ele é **entregue** à aplicação, não quando o efeito acontece.

## Por que isso é rápido sem ser inseguro

O que sai do laço é a **chamada de rede**, não a ordem das operações:

```
hoje:     Consume → Handle → Commit(result)   ──► rede, por registro
no alvo:  Consume → Handle → StoreOffset()    ──► memória, por registro
                                  timer ──► rede, a cada 5s, em background
```

A ordem "efeito primeiro, offset depois" **não muda**. O que muda é quanto do
trabalho confirmado cabe em cada ida ao coordinator.

O preço: a janela de reprocesso cresce de ~1 registro para até
`AutoCommitIntervalMs` de registros. No stock-curve isso é absorvido pelo
`QuoteStore`, que deduplica por `ticker + tradedAt` — a mesma idempotência do
módulo 2, agora fazendo trabalho de verdade.

## Fatos do pacote que o código precisa respeitar

- `StoreOffset(ConsumeResult)` guarda **`result.Offset + 1`** sozinho. Não some 1
  você mesmo nesse caminho.
- `StoreOffset(TopicPartitionOffset)` guarda **exatamente** o que você passar.
  No desvio da DLQ o `+ 1` é seu, como já era com o `Commit`.
- `StoreOffset` **exige** `enable.auto.offset.store = false`.
- Mensagem de EOF **não pode** ser guardada: lança `InvalidOperationException`.
  O laço já faz `continue` em `result.IsPartitionEOF` antes do `Handle` — mantenha
  essa guarda **antes** do `StoreOffset`.
- `Close()` "commits offsets (if auto commit is enabled)". Com o auto-commit
  ligado, a parada graciosa descarrega o store. O `finally` atual continua certo.

## Arquivos tocados

| Arquivo | Mudança |
|---|---|
| `src/StockCurve.Consumer/QuoteConsumer.cs` | `ConsumerConfig`: três chaves |
| `src/StockCurve.Consumer/QuoteConsumer.cs` | laço: `Commit(result)` → `StoreOffset(result)` |
| `src/StockCurve.Consumer/QuoteConsumer.cs` | `DesviarParaDlq`: `Commit([...])` → `StoreOffset(...)` |

É um arquivo só. Se a mudança começar a espalhar, algo saiu do escopo.

## O que NÃO muda

- A ordem **efeito antes do offset**, no caminho feliz e no da DLQ.
- A chave de deduplicação (`ticker + tradedAt`) e o `QuoteStore`.
- `PartitionAssignmentStrategy = CooperativeSticky`.
- O `consumer.Close()` no `finally`.
- O contrato, o produtor e a SPA.

## Como verificar

1. `make up` e `make logs-consumer`: o consumidor sobe e consome normalmente.
2. `make perf`: no AKHQ → Consumer Groups → `stock-curve-chart`, o lag sobe e
   **volta a zero** bem mais rápido que antes.
3. `make produce-poison-message`: a mensagem vai para a DLQ
   (`make consume-dlq`) e o consumo da partição continua.
4. Matar o consumidor no meio da carga e subir de novo: aparecem linhas de
   "cotação repetida" no log — é a janela de reprocesso maior sendo absorvida
   pela deduplicação. Nenhuma cotação some da curva.
