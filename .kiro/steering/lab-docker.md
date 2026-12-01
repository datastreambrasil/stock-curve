---
inclusion: manual
---

# Operar o lab

Invoque com `#lab-docker` quando o ambiente não subir ou você precisar do
comando certo.

Makefile completo: #[[file:Makefile]] · README: #[[file:README.md]]

| Comando | O que faz |
|---|---|
| `make up` | sobe tudo e constrói a imagem do `schema-tool` |
| `make down` | derruba e **apaga os dados** do Kafka (schemas inclusos) |
| `make produce N=50` | publica N cotações de papéis aleatórios |
| `make produce-ticker TICKER=PETR4 N=20` | N cotações do mesmo papel |
| `make produce-poison-message` | publica bytes que não são Avro → DLQ |
| `make consume N=10` | lê o tópico desserializando pelo schema (.NET) |
| `make consume-raw` | lê sem schema — mostra que são só bytes |
| `make consume-dlq` | lê a DLQ com os headers |
| `make schemas` | subjects, versões e modo de compatibilidade |
| `make schema-check FILE=...` | o `.avsc` passa no subject? (exit code importa) |
| `make schema-register FILE=...` | registra como versão nova |
| `make schema-compat MODE=Full` | troca o modo do subject |
| `make contracts` | regera o C# do `.avsc` via Docker (avrogen) |
| `make perf` | carga do k6 contra o produtor |
| `make logs-consumer` | o painel de operação do instrutor |

## Quando dá errado

- **Porta 8081 ocupada** → `SR_PORT=18081 make up`. Só muda o acesso pelo host;
  dentro do compose continua `schema-registry:8081`.
- **Porta 5000** → é o AirPlay no macOS. O produtor usa 5001 por isso.
- **`HttpRequestException` no SchemaTool** → `--no-deps` pula a espera pelo
  healthcheck. A ferramenta já responde "o lab está de pé? make up".
- **Depois de editar o SchemaTool** → `make tools`, senão roda a imagem velha.
