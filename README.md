# CSV Kafka Emitter

Sistema de processamento de segmentações de usuários usando Kafka como message broker, com cache Redis, PostgreSQL e telemetria OpenTelemetry.

## 🏗️ Arquitetura

- **Producer**: Lê arquivo CSV e publica mensagens no Kafka
- **Consumer**: Consome mensagens do Kafka e persiste no PostgreSQL  
- **API**: REST API com cache Redis para consulta de segmentações
- **Telemetria**: Métricas, traces e logs com OpenTelemetry

## 📋 Pré-requisitos

- Docker e Docker Compose
- Go 1.24+
- Make

## 🚀 Início Rápido

### 1. Subir Infraestrutura

```bash
make up-infra
# ou
docker-compose --profile infra up -d
```

⏳ **Aguarde** os serviços ficarem saudáveis (postgres, redis, kafka, zookeeper, e telemetria).

### 2. Aplicar Migrações do Banco

```bash
make migrate-apply
# ou
migrate -path migrations -database "postgres://postgres:password@localhost:5432/appdb?sslmode=disable" up
```

### 3. Criar Tópico Kafka

```bash
make create-topic
# ou
docker-compose exec kafka kafka-topics --create --topic segmentations --bootstrap-server kafka:9092 --partitions 10 --replication-factor 1
```

### 4. Subir Aplicações

```bash
make up-ms
# ou  
docker-compose --profile app up -d
```

## 📡 Endpoints da API

**Base URL**: `http://localhost:8080`

### Documentação Swagger
- 🌐 **Swagger UI**: `http://localhost:8080/swagger`
- 📄 **OpenAPI JSON**: `http://localhost:8080/swagger.json`

### Endpoints

#### GET `/api/v1/users/{user_id}/segmentations`
Recupera segmentações de um usuário específico com cache de 5 minutos.

**Parâmetros:**
- `user_id` (path, obrigatório): ID do usuário (int64)

**Resposta:**
```json
{
  "user_id": 12345,
  "segmentations": {
    "specialties": [
      {
        "name": "cardiology",
        "data": { "experience": "10+ years" }
      }
    ],
    "drugs": [...],
    "patients": [...]
  }
}
```

#### GET `/api/v1/health`
Verifica saúde da API e conexão com banco.

## 🛠️ Serviços de Infraestrutura

| Serviço | Porta | Descrição |
|---------|------|----------|
| PostgreSQL | 5432 | Banco de dados principal |
| Redis | 6379 | Cache para API |
| Kafka | 9092 | Message broker |
| Zookeeper | 2181 | Coordenação Kafka |
| API | 8080 | REST API |
| Kafka UI | 8081 | Interface Kafka |
| Grafana | 3000 | Dashboards de telemetria |
| Prometheus | 9090 | Métricas |
| Tempo | 3200 | Traces distribuídos |

## 📊 Telemetria

Acesse os dashboards de observabilidade:
- **Grafana**: `http://localhost:3000` (admin/admin)
- **Prometheus**: `http://localhost:9090`
- **Kafka UI**: `http://localhost:8081`

## 🔧 Execução Local

### Producer
```bash
go run cmd/producer/main.go -csv segmentations.csv
```

### Consumer
```bash
go run cmd/consumer/main.go
```

### API
```bash
go run cmd/api/main.go -port 8080
```

## 📝 Variáveis de Ambiente

### Configurações Gerais
- `ENV`: ambiente (prod/dev)
- `WORKER_COUNT`: número de workers (padrão: 10)

### Database
- `DATABASE_URL`: connection string PostgreSQL

### Redis
- `REDIS_HOST`: host Redis (padrão: localhost)
- `REDIS_PORT`: porta Redis (padrão: 6379)
- `REDIS_PASSWORD`: senha Redis
- `REDIS_DB`: database Redis (padrão: 0)

### Kafka
- `KAFKA_BROKERS`: brokers Kafka
- `KAFKA_TOPIC`: tópico (padrão: segmentations)
- `KAFKA_CONSUMER_GROUP`: consumer group

## 🔍 Cache Redis

A API implementa cache **cache-aside** com:
- **Key**: `user_segmentations:{user_id}`
- **TTL**: 5 minutos
- **Fallback**: consulta ao banco se cache miss

## 📈 Métricas

O sistema exporta métricas OpenTelemetry:
- `produced_messages`: mensagens produzidas
- `consumed_messages`: mensagens consumidas  
- `message_processing_duration_ms`: tempo de processamento

## 🔄 Comandos Úteis

```bash
# Ver logs
docker-compose logs -f api
docker-compose logs -f producer
docker-compose logs -f consumer

# Recriar serviços
docker-compose --profile app down && docker-compose --profile app up -d

# Limpar tudo
docker-compose --profile all down -v
```

## 📁 Estrutura do Projeto

```
.
├── cmd/                    # Pontos de entrada das aplicações
│   ├── api/               # API REST
│   ├── consumer/          # Consumer Kafka
│   └── producer/          # Producer CSV
├── internal/              # Código interno
│   ├── application/       # Lógica de negócio
│   ├── domain/           # Entidades e interfaces
│   └── infrastructure/   # Implementações externas
├── migrations/           # Migrações do banco
├── pkg/                  # Pacotes compartilhados
├── swagger.json         # Especificação OpenAPI
└── docker-compose.yaml  # Orquestração
```