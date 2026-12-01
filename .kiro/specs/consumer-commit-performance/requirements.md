# Requisitos — tirar o commit de dentro do laço

Hoje o `QuoteConsumer` chama `Commit(result)` **a cada registro**. É uma chamada
de rede síncrona ao coordinator do grupo, dentro do laço: o consumidor só volta
a ler depois que o commit responde. Sob o `make perf` (100 VUs por 50s) o
produtor usa batching e o consumidor não — o lag dispara e demora a baixar.

A troca: **`EnableAutoCommit = true` + `EnableAutoOffsetStore = false` +
`StoreOffset(result)` depois do efeito.** O offset passa a ir para um store em
memória, e um timer o commita em background a cada `AutoCommitIntervalMs`.

A restrição que organiza tudo: **a garantia não pode piorar**. O consumidor é
at-least-once e precisa continuar sendo.

## Requisito 1 — O laço não faz mais uma ida ao coordinator por registro

**Como** operador do stock-curve,
**quero** que o consumidor confirme offsets em lote e em background,
**para** o lag baixar em ritmo compatível com o do produtor.

### Critérios de aceitação

1. O `ConsumerConfig` DEVE ter `EnableAutoCommit = true`,
   `EnableAutoOffsetStore = false` e `AutoCommitIntervalMs` explícito.
2. O laço NÃO DEVE conter chamada a `Commit(result)`.
3. QUANDO um registro for processado com sucesso, O SISTEMA DEVE chamar
   `StoreOffset(result)` — e nada além disso no caminho feliz.

## Requisito 2 — A garantia continua at-least-once

**Como** aluno,
**quero** entender que a troca é de custo, não de semântica,
**para** não concluir que velocidade se compra perdendo mensagem.

### Critérios de aceitação

1. O SISTEMA DEVE chamar `StoreOffset` **depois** de aplicar o efeito na curva,
   nunca antes.
2. SE o processo cair, ENTÃO O SISTEMA DEVE reprocessar os registros cujo offset
   foi guardado mas ainda não commitado — sem perder nenhum.
3. QUANDO uma cotação repetida chegar, O SISTEMA DEVE descartá-la pela
   deduplicação existente (`ticker + tradedAt`) e logar "cotação repetida".
4. QUANDO o consumidor for encerrado graciosamente, O SISTEMA DEVE descarregar
   os offsets guardados — `Close()` commita quando o auto-commit está ligado.

## Requisito 3 — O desvio para a DLQ continua destravando a partição

**Como** operador,
**quero** que a poison message continue sendo desviada e o offset avance,
**para** a partição não travar.

### Critérios de aceitação

1. QUANDO `Consume()` lançar `ConsumeException` com
   `Error.Code == Local_ValueDeserialization`, O SISTEMA DEVE publicar na DLQ
   **antes** de mexer no offset.
2. O SISTEMA DEVE marcar o offset do registro envenenado com
   `StoreOffset(new TopicPartitionOffset(tp, offset + 1))`, e não com `Commit`.
3. QUANDO `make produce-poison-message` rodar, O SISTEMA DEVE seguir consumindo
   as cotações seguintes da mesma partição.

## Requisito 4 — Dá para demonstrar a diferença

**Como** instrutor,
**quero** ver a melhora numa tela,
**para** o desafio ter um critério objetivo.

### Critérios de aceitação

1. QUANDO `make perf` rodar, O SISTEMA DEVE levar o lag do grupo
   `stock-curve-chart` de volta a zero visivelmente mais rápido que na versão
   com commit por registro.
2. A curva na SPA DEVE continuar desenhando durante e depois do teste.

## Fora de escopo

- Paralelizar o processamento ou subir mais réplicas do consumidor.
- Mexer no produtor (`LingerMs`, `CompressionType`, batching).
- Mudar o número de partições do tópico.
- Trocar a chave de deduplicação.
