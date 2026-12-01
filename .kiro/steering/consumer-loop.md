---
inclusion: fileMatch
fileMatchPattern: ["src/StockCurve.Consumer/**/*.cs"]
---

# O laço do consumidor

Referência viva: #[[file:src/StockCurve.Consumer/QuoteConsumer.cs]]

## A ordem é a tese do Módulo 2

`Consume()` → **processa** → `Commit(result)`. O offset só anda depois que o
efeito já está na curva. Morrer entre as duas linhas faz o registro voltar — é
at-least-once de propósito, e a repetição é problema do consumidor.

**Nunca inverta para commitar antes de processar**, e nunca ligue
`EnableAutoCommit`: as duas coisas transformam o laço em at-most-once e matam a
demonstração.

## Configuração que precisa continuar explícita

| Propriedade | Valor | Por quê |
|---|---|---|
| `EnableAutoCommit` | `false` | o default é `true`; um timer de 5s avançaria o offset por baixo do processamento |
| `PartitionAssignmentStrategy` | `CooperativeSticky` | parar o grupo inteiro a cada deploy aparece na tela do gráfico |
| `SubjectNameStrategy` (Avro) | `Topic` | o default 2.16.0 é `Associated` e falha com *"Kafka cluster id could not be resolved"* |

## Idempotência

`QuoteStore.Apply` deduplica pela **chave de negócio** (`ticker + tradedAt`) e
devolve `false` quando a cotação já estava na curva — daí o log "cotação
repetida". É isso que torna o at-least-once aceitável.

## Poison message e DLQ

A falha de desserialização **não** chega como `JsonException`: vem do próprio
`Consume()` como `ConsumeException` com `Error.Code == Local_ValueDeserialization`.
Não existe `ConsumeResult` tipado nesse caminho — existe `ex.ConsumerRecord`,
um `ConsumeResult<byte[],byte[]>` com os bytes crus e o offset.

Consequências, as duas obrigatórias:

1. O envio para `b3.quotes.dlq` é **síncrono, antes do commit** (efeito
   primeiro, offset depois). Em background, um crash perderia a mensagem em vez
   de desviá-la.
2. O commit ali é **explícito** (`cru.Offset + 1`). Sem ele a partição trava.

Headers da DLQ: `x-original-topic`, `x-original-offset`, `x-exception`.

## Não demonstre a deduplicação matando o container

O `QuoteStore` é em memória e morre com o processo: o consumidor que sobe não
tem contra o que comparar e o reprocesso passa em branco. O jeito que funciona é
publicar a mesma cotação duas vezes com o processo vivo.
