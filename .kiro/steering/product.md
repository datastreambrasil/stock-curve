---
inclusion: always
---

# stock-curve — o que é

Laboratório do treinamento **Kafka para times .NET** (Datastream Brasil, 4 módulos
de 4h). Um produtor publica cotações da B3 em `b3.quotes`, um consumidor aplica
cada cotação numa curva de preço em memória, e uma SPA desenha o gráfico.

O código existe para **ser lido em sala**, não para ir a produção. Toda decisão
de design é subordinada a isso:

- **Legibilidade acima de completude.** Se uma abstração deixa o laço do
  consumidor menos óbvio, ela não entra.
- **Caminho feliz.** Já existiram `/stats` (offsets, lag, contadores) e
  `/chaos/crash` — foram removidos a pedido. Instrumentação de demonstração só
  engorda o código que o aluno precisa ler. Não os reintroduza.
- **A tela é o resultado, não o painel.** Offset, lag, duplicata e estado do
  grupo são assunto do instrutor (`make logs-consumer`), nunca da SPA.
- **Nada de Java, Python ou pseudocódigo** em exemplo nenhum.

Quem lê: pessoa desenvolvedora .NET, primeiro contato sério com Kafka.
