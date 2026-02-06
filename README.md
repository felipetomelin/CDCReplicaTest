# CDC Replica Test - POC

POC para teste de CDC (Change Data Capture) do MongoDB via Kafka para RavenDB com métricas de performance.

## Arquitetura

```
MongoDB (ReplicaSet) → Change Stream → Kafka (KRaft) → RavenDB
                                ↓
                          MetricsService
```

## Pré-requisitos

- Docker e Docker Compose
- .NET 8 SDK

## Como executar

### 1. Subir a infraestrutura

```bash
docker-compose up -d
```

Aguarde ~30 segundos para o MongoDB inicializar o ReplicaSet.

### 2. Verificar se os serviços estão rodando

```bash
docker-compose ps
```

### 3. Executar a aplicação

```bash
cd src/CDCReplicaTest
dotnet run
```

## Endpoints disponíveis

| Endpoint                             | Descrição        |
| ------------------------------------ | ---------------- |
| `http://localhost:5000/swagger`      | Swagger UI       |
| `http://localhost:5000/api/products` | CRUD de produtos |
| `http://localhost:5000/api/metrics`  | Métricas de CDC  |
| `http://localhost:5000/health`       | Health check     |

## Interfaces de administração

| Interface          | URL                   | Observação                    |
| ------------------ | --------------------- | ----------------------------- |
| **RavenDB Studio** | http://localhost:8080 | Documentos, índices, queries. |

**Mongo Express e Kafka UI** estão comentados no `docker-compose.yml` (imagens no Docker Hub; se o pull falhar na sua rede, essas UIs não sobem). Alternativas:

- **MongoDB:** [MongoDB Compass](https://www.mongodb.com/products/compass) em `mongodb://localhost:27017`, ou: `docker exec -it mongodb-cdc mongosh`
- **Kafka:** `docker exec -it kafka-cdc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` (tópicos). Mensagens: `docker exec -it kafka-cdc /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic cdc-events --from-beginning`
- Quando o Hub funcionar, descomente `mongo-express` e `kafka-ui` no `docker-compose.yml`.

## Testando o CDC

1. Acesse o Swagger: http://localhost:5000/swagger
2. Crie um produto via `POST /api/products`:
   ```json
   {
     "name": "Produto Teste",
     "price": 99.9,
     "quantity": 10
   }
   ```
3. Verifique as métricas: `GET /api/metrics`
4. Confira o documento replicado no RavenDB Studio: http://localhost:8080

### Se não replicar para o RavenDB

- No **RavenDB Studio** (http://localhost:8080), selecione o database **CDCTest** (menu à esquerda). Os documentos replicados ficam nesse database.
- Veja os **logs da aplicação**: erros do consumer (Kafka) ou ao gravar no RavenDB aparecem no console onde você rodou `dotnet run`.
- Confirme que **Kafka** está acessível em `localhost:9094` e **RavenDB** em `localhost:8080` (navegador ou `curl`).
- Liste os tópicos no Kafka: `docker exec -it kafka-cdc /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list`. Deve existir `cdc-events` após criar um produto.

## Métricas coletadas

- **Latência E2E**: Tempo total do write no MongoDB até persistir no RavenDB
- **Latência Change Stream**: Tempo para detectar a mudança
- **Latência Kafka Publish**: Tempo para publicar no Kafka
- **Latência Kafka Consume**: Tempo na fila até ser consumido
- **Latência RavenDB Write**: Tempo para persistir no Raven
- **Throughput**: Eventos processados por segundo
- **Percentis (p50, p95, p99)**: Distribuição das latências

## Exemplo de resposta de métricas

```json
{
  "summary": {
    "totalEventsProcessed": 100,
    "avgEndToEndLatencyMs": 45.2,
    "avgChangeStreamLatencyMs": 12.1,
    "avgKafkaPublishLatencyMs": 8.5,
    "avgKafkaConsumeLatencyMs": 15.3,
    "avgRavenWriteLatencyMs": 9.3,
    "eventsPerSecond": 33.5,
    "uptimeSeconds": 3600
  },
  "percentiles": {
    "p50EndToEndMs": 42,
    "p95EndToEndMs": 78,
    "p99EndToEndMs": 120
  },
  "operationCounts": {
    "inserts": 80,
    "updates": 15,
    "deletes": 5
  }
}
```

## Parar os serviços

```bash
docker-compose down
```

Para remover também os volumes (dados):

```bash
docker-compose down -v
```
