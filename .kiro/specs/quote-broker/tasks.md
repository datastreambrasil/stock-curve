# Tarefas — campo `broker` na cotação

- [x] 1. Evoluir o contrato
  - Adicionar `broker` como `["null","string"]` com `default: null` em
    `contracts/quote.avsc`
  - Rodar `make schema-check FILE=contracts/quote.avsc` e confirmar exit code 0
  - _Requisitos: 1.1, 1.2_

- [x] 2. Registrar a versão nova e regerar o C#
  - `make schema-register FILE=contracts/quote.avsc`
  - `make contracts` para regerar `src/StockCurve.Contracts/Generated/`
  - Conferir que o `Quote.cs` gerado tem a propriedade `broker`
  - _Requisitos: 1.3_

- [x] 3. Publicar a corretora no produtor
  - Adicionar `string? Broker` ao record `Quote` do produtor
  - Sortear de uma lista fixa de corretoras no `QuoteGenerator`
  - Mapear domínio → contrato no `QuoteProducer`, sem mexer na chave da mensagem
  - _Requisitos: 2.1, 2.2_

- [x] 4. Levar a corretora até a API do consumidor
  - Adicionar `string? Broker` ao record `Quote` do consumidor
  - Mapear contrato → domínio no `QuoteConsumer.Handle`
  - Adicionar `Broker` ao `QuotePoint`, sem tocar na chave de deduplicação
  - _Requisitos: 3.1, 3.2_

- [x] 5. Mostrar a corretora na tela
  - Adicionar `broker: string | null` à interface `QuotePoint` em `api.ts`
  - Adicionar o quinto tile ao `index.html`
  - Preencher no `main.ts` a partir do ponto mais recente, com `—` quando nulo
  - _Requisitos: 4.1, 4.2, 4.3_

- [x] 6. Verificar ponta a ponta
  - `make produce N=5` e `make consume N=5`: a corretora aparece no payload
  - A tela mostra o tile preenchido
  - Os pontos publicados antes do registro continuam na curva, com `—`
  - _Requisitos: 1.4, 4.2_
