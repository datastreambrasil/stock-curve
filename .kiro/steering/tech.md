---
inclusion: always
---

# Stack

| Peça | Tecnologia |
|---|---|
| Produtor / Consumidor / SchemaTool | .NET 10 (`net10.0`), minimal API |
| Cliente Kafka | `Confluent.Kafka` 2.16.0 |
| Contrato | Avro — `Confluent.SchemaRegistry[.Serdes.Avro]` 2.16.0 + `Apache.Avro` 1.12.2 |
| Broker | Apache Kafka em KRaft (sem ZooKeeper), 3 partições |
| Registry | `cp-schema-registry` 7.7.1 |
| SPA | Vite + TypeScript + Chart.js |
| Orquestração | Docker Compose + Makefile |

Portas no host: produtor `5001` (5000 é do AirPlay no macOS), consumidor `5002`,
SPA `5173`, AKHQ `8080`, Schema Registry `8081`, Toxiproxy `8474`.

## Regra que não se negocia

**Nunca escreva uma propriedade do Confluent.Kafka de memória.** A doc com o
default de cada uma está no XML do pacote instalado:

```
~/.nuget/packages/confluent.kafka/2.16.0/lib/net10.0/Confluent.Kafka.xml
```

Fale a língua do pacote, não a do protocolo: `Consume()` e não `poll()`,
`EnableAutoCommit` e não `enable.auto.commit`, `AutoOffsetReset.Error` e não
`none`. Operação também em .NET (`IAdminClient`), não em `kafka-*.sh`.
