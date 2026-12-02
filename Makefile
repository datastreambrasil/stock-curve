COMPOSE := docker compose
KAFKA   := $(COMPOSE) exec kafka /opt/kafka/bin
SCHEMA  := SR_PORT=$(SR_PORT) $(COMPOSE) --profile tools run --rm --no-deps schema-tool
TOPIC   := b3.quotes
DLQ     := b3.quotes.dlq
SUBJECT := b3.quotes-value
# .avsc usado por schema-check / schema-register
FILE    ?= contracts/quote.avsc
N       ?= 10
# Latencia injetada pelo Toxiproxy entre o produtor e o Kafka, em ms.
MS      ?= 3
# Porta do Schema Registry no host. 8081 e a canonica; troque se ja estiver
# ocupada na sua maquina: SR_PORT=18081 make up
SR_PORT ?= 8081
# Cluster de 3 brokers do modulo 4, so para encenar a crise 4 (ver ops/).
CRISE  := $(COMPOSE) -f ops/docker-compose.yml
CK     := $(CRISE) exec -T k1 /opt/kafka/bin
DESC   := --describe --topic pedidos

.DEFAULT_GOAL := help

help: ## Lista os comandos disponíveis
	@grep -E '^[a-zA-Z-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Sobe Kafka, Schema Registry, Toxiproxy, AKHQ, produtor, consumidor e SPA
	LATENCY_MS=$(MS) SR_PORT=$(SR_PORT) $(COMPOSE) up -d --build
	@$(MAKE) --no-print-directory tools
	@echo ""
	@echo "  Curva     http://localhost:5173  (SPA)"
	@echo "  Consumidor http://localhost:5002"
	@echo "  Produtor  http://localhost:5001"
	@echo "  AKHQ      http://localhost:8080"
	@echo "  Registry  http://localhost:$(SR_PORT)  (Schema Registry)"
	@echo "  Toxiproxy http://localhost:8474  (latencia: $(MS)ms)"

down: ## Derruba tudo e apaga os dados do Kafka (schemas incluidos)
	SR_PORT=$(SR_PORT) $(COMPOSE) down -v

logs: ## Acompanha o log do produtor
	$(COMPOSE) logs -f producer

logs-consumer: ## Acompanha o log do consumidor
	$(COMPOSE) logs -f consumer

produce: ## Publica N cotações (make produce N=50)
	@for i in $$(seq 1 $(N)); do \
		curl -s -X POST http://localhost:5001/quotes; echo; \
	done

produce-ticker: ## Publica N cotações do mesmo papel (make produce-ticker TICKER=PETR4)
	@for i in $$(seq 1 $(N)); do \
		curl -s -X POST http://localhost:5001/quotes/$(or $(TICKER),PETR4); echo; \
	done

produce-poison-message: ## Publica bytes que nao sao Avro (o consumidor manda para a DLQ)
	@curl -s -X POST http://localhost:5001/quotes/poison; echo

consume-dlq: ## Lê a DLQ do início, mostrando os headers de cada mensagem
	$(KAFKA)/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
		--topic $(DLQ) --from-beginning \
		--property print.key=true --property print.headers=true

feed: ## Publica cotações sem parar, para a curva andar na tela (Ctrl+C encerra)
	@echo "  publicando em http://localhost:5001 — Ctrl+C para parar"
	@while true; do \
		curl -s -X POST http://localhost:5001/quotes > /dev/null; \
		sleep 0.2; \
	done

perf: ## Roda o teste de carga do k6 contra o produtor
	LATENCY_MS=$(MS) SR_PORT=$(SR_PORT) $(COMPOSE) --profile perf run --rm k6

topic: ## Mostra partições e réplicas do tópico
	$(KAFKA)/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic $(TOPIC)

# Em .NET, e nao pelo kafka-avro-console-consumer: o console consumer do Java
# nao converte o logical type decimal e mostra o preco como bytes crus.
consume: ## Lê o tópico do início, desserializando o Avro pelo schema registrado
	@$(SCHEMA) tail $(or $(N),10)

consume-raw: ## Lê o tópico sem o schema — mostra que sem o registry são só bytes
	$(KAFKA)/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
		--topic $(TOPIC) --from-beginning \
		--property print.key=true --property print.partition=true

schemas: ## Lista os subjects, as versões e o modo de compatibilidade
	@$(SCHEMA) list

schema-check: ## O .avsc passa no subject? (make schema-check FILE=contracts/...)
	@$(SCHEMA) check /$(FILE)

schema-register: ## Registra o .avsc como versão nova (make schema-register FILE=...)
	@$(SCHEMA) register /$(FILE)

schema-compat: ## Troca o modo do subject (make schema-compat MODE=Full)
	@$(SCHEMA) compat $(or $(MODE),Backward)

tools: ## Reconstrói a imagem do schema-tool (rode depois de editar o SchemaTool)
	@SR_PORT=$(SR_PORT) $(COMPOSE) --profile tools build -q schema-tool

contracts: ## Regera o C# a partir de contracts/quote.avsc, via Docker (avrogen não precisa estar instalado)
	@SR_PORT=$(SR_PORT) $(COMPOSE) --profile tools build -q avrogen
	rm -rf src/StockCurve.Contracts/Generated
	@SR_PORT=$(SR_PORT) $(COMPOSE) --profile tools run --rm --no-deps avrogen \
		-s contracts/quote.avsc src/StockCurve.Contracts/Generated
	@echo "  gerado em src/StockCurve.Contracts/Generated"

count: ## Mostra o último offset de cada partição (quantas mensagens entraram)
	$(KAFKA)/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $(TOPIC)

size: ## Bytes no disco, mensagens e média de bytes/mensagem (efeito da compressão)
	@bytes=$$($(KAFKA)/kafka-log-dirs.sh --bootstrap-server kafka:9092 \
		--topic-list $(TOPIC) --describe \
		| tail -1 | tr ',' '\n' | grep '"size"' | cut -d: -f2 | awk '{s+=$$1} END {print s}'); \
	msgs=$$($(KAFKA)/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $(TOPIC) \
		| awk -F: '{s+=$$3} END {print s}'); \
	awk -v b=$$bytes -v m=$$msgs 'BEGIN {printf "  %d bytes / %d mensagens = %.1f bytes por mensagem\n", b, m, (m ? b/m : 0)}'

# ---------------------------------------------------------------- Crise 4 (modulo 4)
# Encenacao ao vivo de replica atrasada e particao sem dono. Precisa de tres
# brokers, por isso roda no cluster separado de ops/ e nao no lab do stock-curve.
# Nenhuma porta e publicada: tudo entra por docker compose exec.

crise4-up: ## Crise 4: sobe o cluster de 3 brokers e cria os tópicos
	$(CRISE) up -d
	@echo "  esperando os 3 brokers entrarem no cluster..."
	@for i in $$(seq 1 40); do \
		n=$$($(CK)/kafka-broker-api-versions.sh --bootstrap-server k1:9092 2>/dev/null \
			| grep -c "id:" || true); \
		[ "$$n" = "3" ] && break; sleep 3; \
	done
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --create --topic pedidos \
		--partitions 3 --replication-factor 3 >/dev/null 2>&1 || true
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --create --topic cobranca \
		--replica-assignment 2:3 >/dev/null 2>&1 || true
	@echo "  pronto. 'make crise4-estado' mostra o desenho inicial."

crise4-estado: ## Crise 4: mostra líder, réplicas e ISR dos dois tópicos
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 $(DESC)
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --topic cobranca

crise4a: ## 4a: reinicia o broker 2 e desequilibra a liderança
	$(CRISE) restart k2
	@echo "  esperando o broker 2 voltar ao ISR..."
	@sleep 20
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 $(DESC)
	@echo ""
	@echo "  compare Leader com o PRIMEIRO da lista Replicas."

crise4a-fix: ## 4a: devolve a liderança ao preferido
	@$(CK)/kafka-leader-election.sh --bootstrap-server k1:9092 \
		--election-type PREFERRED --all-topic-partitions
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 $(DESC)

crise4b: ## 4b: mata o broker 3 de vez e mostra as partições sub-replicadas
	$(CRISE) stop k3
	@sleep 15
	@echo ""
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --under-replicated-partitions
	@echo "  Replicas ainda lista o 3; Isr nao. Essa e a definicao de sub-replicada."

crise4b-voltar: ## 4b: o broker volta — e o ISR se recompõe sozinho, sem comando nenhum
	$(CRISE) start k3
	@echo "  ninguem rodou nada. Acompanhando o ISR se recompor:"
	@for i in 1 2 3 4 5 6 7 8 9 10; do \
		sleep 4; \
		$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --topic pedidos \
			2>/dev/null | grep "Partition: 0"; \
		$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --topic pedidos \
			2>/dev/null | grep -q "Partition: 0.*Isr: [0-9],[0-9],[0-9]" && break; \
	done

crise4b-plano: ## 4b: mostra e grava o plano de reatribuição (RF 3 -> 2)
	@printf '%s\n' \
		'{"version":1,"partitions":[' \
		' {"topic":"pedidos","partition":0,"replicas":[2,1]},' \
		' {"topic":"pedidos","partition":1,"replicas":[1,2]},' \
		' {"topic":"pedidos","partition":2,"replicas":[1,2]}]}' \
		| tee /tmp/plan.json
	@$(CRISE) cp /tmp/plan.json k1:/tmp/plan.json
	@echo "  plano gravado em /tmp/plan.json dentro do k1."

crise4b-fix: ## 4b: executa a reatribuição e confere
	@$(CK)/kafka-reassign-partitions.sh --bootstrap-server k1:9092 \
		--reassignment-json-file /tmp/plan.json --execute
	@sleep 8
	@$(CK)/kafka-reassign-partitions.sh --bootstrap-server k1:9092 \
		--reassignment-json-file /tmp/plan.json --verify
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 $(DESC)

crise4c: ## 4c: encena a partição sem dono (ISR inteiro no chão)
	@$(CRISE) start k3 >/dev/null
	@echo "  esperando o broker 3 voltar ao ISR de cobranca..."
	@for i in $$(seq 1 30); do \
		$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --topic cobranca 2>/dev/null \
			| grep -qE "Isr: (2,3|3,2)" && break; sleep 3; \
	done
	@echo "  5 mensagens, com os dois brokers no ar:"
	@$(CRISE) exec -T k1 sh -c 'for i in 1 2 3 4 5; do echo msg-$$i; done | \
		/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server k1:9092 --topic cobranca'
	$(CRISE) stop k3
	@sleep 14
	@echo "  mais 3, agora SO no broker 2 — o 3 ficou para tras:"
	@$(CRISE) exec -T k1 sh -c 'for i in 6 7 8; do echo msg-$$i; done | \
		/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server k1:9092 --topic cobranca'
	@$(CK)/kafka-get-offsets.sh --bootstrap-server k1:9092 --topic cobranca
	$(CRISE) stop k2
	@sleep 10
	$(CRISE) start k3
	@sleep 20
	@echo ""
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --unavailable-partitions
	@echo "  Leader: none e Isr vazio. A eleicao limpa nem tem candidato:"
	-@$(CK)/kafka-leader-election.sh --bootstrap-server k1:9092 \
		--election-type PREFERRED --topic cobranca --partition 0 2>&1 | head -2

crise4c-fix: ## 4c: aperta o botão vermelho (UNCLEAN) e mede o que se perdeu
	@$(CK)/kafka-leader-election.sh --bootstrap-server k1:9092 \
		--election-type UNCLEAN --topic cobranca --partition 0
	@$(CK)/kafka-topics.sh --bootstrap-server k1:9092 --describe --topic cobranca
	@echo "  eram 8 mensagens. Fim da fila agora:"
	@$(CK)/kafka-get-offsets.sh --bootstrap-server k1:9092 --topic cobranca

crise4-down: ## Crise 4: derruba o cluster de 3 brokers e apaga os dados
	$(CRISE) down -v

.PHONY: crise4-up crise4-estado crise4a crise4a-fix crise4b crise4b-voltar crise4b-plano crise4b-fix crise4c crise4c-fix crise4-down
.PHONY: help up down logs logs-consumer produce produce-ticker produce-poison-message consume-dlq feed perf topic consume consume-raw count size schemas schema-check schema-register schema-compat tools contracts
