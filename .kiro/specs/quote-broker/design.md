# Design — campo `broker` na cotação

## Decisão de contrato

O campo entra como **união nulável com default**:

```json
{
  "name": "broker",
  "type": ["null", "string"],
  "default": null,
  "doc": "Corretora que executou o negocio. Nulavel: cotacoes publicadas antes desta versao nao tem o campo."
}
```

Por quê, e não `{"type":"string","default":""}`:

- `""` **mente** — string vazia é um valor válido, e o leitor não distingue
  "não informado" de "informado como vazio". `null` diz a verdade.
- `["null","string"]` com default passa em **Backward, Forward e Full**. É o
  caminho padrão de campo novo.
- O default **não está no dado**: ele entra na resolução de schema, na leitura.
  Cotação gravada pela versão anterior volta com `broker = null` sem reescrever
  nada no tópico.

Consequência que vale dizer em voz alta: **nulável é escolha de ida**. Promover
`["null","string"]` para `string` depois **não passa** (`TYPE_MISMATCH`) — união
e string são tipos diferentes.

## O caminho do campo

```
QuoteGenerator ─┐
                ├─ Quote (produtor)  ──► b3.contracts.Quote ──► b3.quotes
                │                          (Avro + registry)
                                                   │
                                                   ▼
web (tile) ◄── api.ts ◄── GET /quotes/{t} ◄── QuotePoint ◄── Quote (consumidor)
```

Produtor e consumidor continuam com **modelo interno próprio**: o tipo gerado
pelo avrogen só aparece no limite, nos dois mapeamentos. É a camada
anticorrupção do módulo 3, e o campo novo não é desculpa para furá-la.

## Arquivos tocados

| Peça | Arquivo | Mudança |
|---|---|---|
| Contrato | `contracts/quote.avsc` | campo `broker` |
| Contrato | `src/StockCurve.Contracts/Generated/` | regerado por `make contracts` |
| Produtor | `Quote.cs` | `string? Broker` no record |
| Produtor | `QuoteGenerator.cs` | sorteia da lista de corretoras |
| Produtor | `QuoteProducer.cs` | mapeia domínio → contrato |
| Consumidor | `Quote.cs` | `string? Broker` no record |
| Consumidor | `QuoteConsumer.cs` | mapeia contrato → domínio |
| Consumidor | `QuoteStore.cs` | `broker` em `QuotePoint` |
| Front | `web/src/api.ts` | `broker: string \| null` em `QuotePoint` |
| Front | `web/index.html` | quinto tile |
| Front | `web/src/main.ts` | preenche o tile, `—` quando nulo |

## O que NÃO muda

- **Chave da mensagem**: continua o `ticker`. Partição e ordem por papel não se
  movem.
- **Chave de deduplicação**: continua `ticker + tradedAt`. Se a corretora
  entrasse aqui, a mesma cotação reprocessada com outro valor viraria dois
  pontos — exatamente o bug que a dedup existe para evitar.
- **Modo de compatibilidade do subject**: continua BACKWARD. A mudança é
  aditiva justamente para não precisar mexer nele.
- **`TickerSummary`**: o tile lê o último ponto da curva, que o front já tem.
  Passar pelo resumo é extensão, não requisito.

## Bordas

| Situação | Comportamento |
|---|---|
| Cotação da versão anterior | `broker = null`, tile mostra `—` |
| Curva vazia | tile mostra `—`, como os demais |
| Poison message | segue para a DLQ pelo caminho existente; o campo novo não muda nada ali |

## Como verificar

1. `make schema-check FILE=contracts/quote.avsc` → sai 0.
2. `make produce N=5` → `make consume N=5` mostra a corretora no payload.
3. A tela em `localhost:5173` mostra o tile preenchido.
4. Os pontos publicados **antes** do registro continuam na curva com `—`.
