---
inclusion: auto
name: avro-armadilhas
description: Armadilhas já pagas com Avro, Schema Registry e logical types neste projeto. Use antes de "consertar" configuração de serializer, conversão de preço, cache do registry ou o comando de leitura do tópico.
---

# Não "conserte" de volta

Cada item aqui já custou tempo. A forma atual é a certa.

## `SubjectNameStrategy = Topic` é explícito de propósito

O default do Confluent.SchemaRegistry 2.16.0 virou `Associated`, que resolve o
cluster id do broker **antes** de serializar e falha com *"The Kafka cluster id
could not be resolved"* quando o produtor ainda não falou com o Kafka. Fixar
`Topic` também é o que dá o subject `b3.quotes-value` que o resto do material cita.

## O logical type `decimal` exige escala EXATA

`new AvroDecimal(38.5m)` (escala 1) estoura contra um schema de `scale: 2`.
Toda conversão passa por `Precos.ParaAvro` / `Precos.ParaDecimal`, que forçam a
escala com `+ 0.00m` — e **só** por lá.
#[[file:src/StockCurve.Contracts/Precos.cs]]

## `make consume` é .NET, não `kafka-avro-console-consumer`

O console consumer do Java não converte o logical type `decimal`: mostra o
preço como bytes crus com os converters desligados e **quebra**
(`ClassCastException`) com eles ligados. O AKHQ converte certo; o SchemaTool
também.

## O `register` precisa de `ClearLatestCaches()` entre registrar e reler

Ele consulta a latest **antes** (para saber a baseline) e **depois** (para
reportar a versão nova). Sem limpar, a segunda leitura volta do cache e o
comando reporta a versão **velha**. Já passou despercebido uma vez.

Detecção de "mesmo schema" é por **id**, não por número de versão:
`RegisterSchemaAsync` devolve o id, e id igual ao da baseline significa que
nenhuma versão foi criada.

## Os alvos `schema-*` / `consume` usam `--rm --no-deps` — e isso não é detalhe

Com `--build`: ~2,5 s e **87 linhas** de log. Sem `--build`, mas resolvendo
`depends_on`: ~1,5 s e 10 linhas. Com `--no-deps`: **~0,5 s e 4 linhas**. A
imagem é construída uma vez no `make up`; `make tools` reconstrói.
**Não reintroduza `--build` no macro `SCHEMA`.**

E **não filtre o ruído restante com `| grep`**: isso destrói o exit code, e o
`schema-check` depende dele.

## Resolução de schema: o default entra na leitura

O default **não está no dado**. Reader v2 lendo payload v1 recebe
`currency = "BRL"`; reader v1 lendo payload v2 descarta o campo.
