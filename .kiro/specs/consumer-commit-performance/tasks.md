# Tarefas — tirar o commit de dentro do laço

- [ ] 1. Medir o ponto de partida
  - `make up`, depois `make perf`
  - Anotar quanto tempo o lag de `stock-curve-chart` leva para voltar a zero
    (AKHQ → Consumer Groups)
  - _Requisitos: 4.1_

- [ ] 2. Trocar as chaves no ConsumerConfig
  - Em `QuoteConsumer.ConsumeUntilStopped`: `EnableAutoCommit = true`,
    `EnableAutoOffsetStore = false`, `AutoCommitIntervalMs = 5000`
  - Comentar **por que** as duas primeiras andam juntas
  - _Requisitos: 1.1_

- [ ] 3. Trocar o commit do caminho feliz
  - `consumer.Commit(result)` → `consumer.StoreOffset(result)`, mantendo a
    chamada **depois** do `Handle(result)`
  - Manter a guarda de `IsPartitionEOF` antes do `StoreOffset`: mensagem de EOF
    lança `InvalidOperationException` se for guardada
  - _Requisitos: 1.2, 1.3, 2.1_

- [ ] 4. Trocar o commit do desvio para a DLQ
  - Em `DesviarParaDlq`: `Commit([new TopicPartitionOffset(tp, offset + 1)])` →
    `StoreOffset(new TopicPartitionOffset(tp, offset + 1))`
  - Manter a publicação na DLQ **antes** de marcar o offset
  - _Requisitos: 3.1, 3.2_

- [ ] 5. Verificar que a garantia não piorou
  - `make produce-poison-message` e `make consume-dlq`: a mensagem foi desviada
    e a partição não travou
  - Matar o consumidor durante o `make perf` e subir de novo: o log mostra
    "cotação repetida" e nenhuma cotação some da curva
  - _Requisitos: 2.2, 2.3, 3.3_

- [ ] 6. Medir de novo e comparar
  - `make perf` outra vez, com o mesmo critério da tarefa 1
  - Registrar os dois tempos lado a lado
  - _Requisitos: 4.1, 4.2_
