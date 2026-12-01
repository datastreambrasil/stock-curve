# Requisitos — campo `broker` na cotação

Adicionar a corretora que executou o negócio ao contrato de `b3.quotes`, e
fazê-la atravessar as três peças: produtor, consumidor e tela.

A restrição que organiza tudo: **o tópico já tem cotações publicadas**, e um
consumidor antigo pode estar rodando. A mudança precisa ser aditiva.

## Requisito 1 — O contrato carrega a corretora

**Como** consumidor de `b3.quotes`,
**quero** saber qual corretora executou o negócio,
**para** mostrar a origem de cada ponto da curva.

### Critérios de aceitação

1. QUANDO o `contracts/quote.avsc` for lido, O SISTEMA DEVE conter o campo
   `broker` do tipo `["null","string"]` com `default: null`.
2. QUANDO `make schema-check FILE=contracts/quote.avsc` rodar contra o subject
   `b3.quotes-value` em BACKWARD, O SISTEMA DEVE sair com código 0.
3. QUANDO `make schema-register` registrar o `.avsc`, O SISTEMA DEVE criar uma
   versão nova do subject (id diferente da baseline).
4. SE a cotação lida tiver sido publicada antes desta versão, ENTÃO O SISTEMA
   DEVE entregar `broker = null` ao consumidor, sem erro de desserialização.

## Requisito 2 — O produtor preenche a corretora

**Como** instrutor,
**quero** que cada cotação publicada traga uma corretora,
**para** a tela ter o que mostrar sem precisar de carga especial.

### Critérios de aceitação

1. QUANDO `POST /quotes` ou `POST /quotes/{ticker}` gerar uma cotação, O SISTEMA
   DEVE preencher `broker` com um valor da lista de corretoras conhecidas.
2. O SISTEMA DEVE manter a chave da mensagem igual ao `ticker` — a corretora
   **não** entra na chave nem na escolha de partição.
3. QUANDO `POST /quotes/poison` for chamado, O SISTEMA DEVE continuar publicando
   bytes que não são Avro, sem passar pelo contrato.

## Requisito 3 — O consumidor expõe a corretora

**Como** tela,
**quero** receber a corretora junto de cada ponto da curva,
**para** exibi-la sem uma segunda chamada.

### Critérios de aceitação

1. QUANDO `GET /quotes/{ticker}` responder, O SISTEMA DEVE incluir `broker` em
   cada ponto, com `null` quando a cotação não trouxe o campo.
2. O SISTEMA DEVE manter a chave de deduplicação em `ticker + tradedAt` — a
   corretora **não** participa da idempotência.
3. QUANDO uma cotação repetida chegar, O SISTEMA DEVE continuar descartando-a e
   logando "cotação repetida", independentemente da corretora.

## Requisito 4 — A tela mostra a corretora

**Como** aluno,
**quero** ver a corretora do último negócio na tela,
**para** enxergar o campo novo chegando ponta a ponta.

### Critérios de aceitação

1. QUANDO a curva tiver ao menos um ponto, O SISTEMA DEVE exibir a corretora do
   negócio mais recente num tile próprio.
2. SE o ponto mais recente não tiver corretora, ENTÃO O SISTEMA DEVE exibir `—`.
3. O SISTEMA DEVE manter a tela read-only: nenhum controle novo, nenhum dado de
   operação (offset, lag, grupo).

## Fora de escopo

- Filtrar ou agrupar a curva por corretora.
- Corretora na chave da mensagem ou na deduplicação.
- Mudar o modo de compatibilidade do subject.
