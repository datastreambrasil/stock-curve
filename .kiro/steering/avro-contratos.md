---
inclusion: auto
name: avro-contratos
description: Contrato Avro, Schema Registry e evolução de schema. Use ao criar ou alterar um .avsc, registrar versão, mexer no SchemaTool ou responder sobre modos de compatibilidade.
---

# Contrato e evolução

O contrato: #[[file:contracts/quote.avsc]] · evoluções do hands-on:
#[[folder:contracts/evolucoes]]

O subject é **`b3.quotes-value`** (estratégia `Topic`). A chave é string crua, o
ticker — `b3.quotes-key` não existe.

## Envelope do byte

`magic byte 0x00` + **4 bytes de id big-endian** + payload. Medido com
`{ticker:"PETR4", price:38.42, volume:100}`: Avro 5+16 = **21 B**, Protobuf
5+1+18 = **24 B**, JSON Schema 5+45 = **50 B**.

## Matriz de compatibilidade (BACKWARD · FORWARD · FULL)

| Operação | BW | FW | FULL |
|---|---|---|---|
| campo novo **com** default | SIM | SIM | SIM |
| campo novo **sem** default | NÃO | SIM | NÃO |
| remove campo **sem** default | SIM | NÃO | NÃO |
| `int` → `long` (promoção) | SIM | NÃO | NÃO |
| renomear com alias (alias é conceito de *reader*) | SIM | NÃO | NÃO |
| `double` → `string` | NÃO | NÃO | NÃO |

Os erros reais do registry são só dois: `READER_FIELD_MISSING_DEFAULT_VALUE` e
`TYPE_MISMATCH`.

## A regra prática

**Fique em BACKWARD e mantenha as mudanças aditivas.** Campo novo entra como
`["null","int"]` com `default null` — passa em Backward, Forward e Full.
`default: 0` mente (zero é valor válido); `null` diz a verdade.

Mas nulável é **escolha de ida**: promover `["null","int"]` para `int` **não
passa** (`TYPE_MISMATCH`), porque union e int são tipos diferentes. Já
`{"type":"int","default":0}` → `{"type":"int"}` passa, porque BACKWARD compara
só com a latest.

## Compatibilidade é sempre contra uma baseline

Em subject **vazio** qualquer schema é aceito — é a v1, não há com o que
comparar. Por isso `make schema-register FILE=...sem-default.avsc` num lab
recém-subido **passa**, e o aluno conclui que o registry não checa nada. Rode
`make produce N=1` antes do exercício.

Trocar o modo de um subject vale na hora e **não revalida o histórico**.
Apertar para `_TRANSITIVE` com histórico já incompatível **trava** o subject —
nem mudança aditiva entra mais (409). Voltar a herdar o global é
`DELETE /config/{subject}`, **REST-only**: o cliente .NET 2.16.0 não expõe.

## Nada aqui é de memória

Todos esses números saíram de um `cp-schema-registry:7.7.1` local e do pacote
2.16.0. **Se for mexer neles, meça de novo.**
