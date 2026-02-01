# Arquitetura de Pipeline - Laboratório de Estudos

> Um laboratório prático para explorar a **Arquitetura de Pipeline (Pipe-and-Filter)** em suas variantes monolítica e distribuída.

## Índice

- [Fundamentos Teóricos](#fundamentos-teóricos)
  - [O que é Arquitetura de Pipeline?](#o-que-é-arquitetura-de-pipeline)
  - [Componentes Principais](#componentes-principais)
  - [Tipos de Filtros](#tipos-de-filtros)
  - [Monolítico vs Distribuído](#monolítico-vs-distribuído)
- [Este Projeto](#este-projeto)
  - [Caso de Uso: Sistema de Alarmes](#caso-de-uso-sistema-de-alarmes)
  - [Estrutura do Projeto](#estrutura-do-projeto)
- [Como Executar](#como-executar)
  - [Pipeline Monolítico](#pipeline-monolítico)
  - [Pipeline Distribuído](#pipeline-distribuído)
- [Análise Comparativa](#análise-comparativa)
- [Referências](#referências)

---

## Fundamentos Teóricos

### O que é Arquitetura de Pipeline?

A **Arquitetura de Pipeline**, também conhecida como **Pipe-and-Filter**, é um estilo arquitetural onde dados fluem unidirecionalmente através de uma sequência de componentes de processamento.

```
┌────────┐     ┌────────┐     ┌────────┐     ┌────────┐
│ Filtro │────▶│ Filtro │────▶│ Filtro │────▶│ Filtro │
│   A    │     │   B    │     │   C    │     │   D    │
└────────┘     └────────┘     └────────┘     └────────┘
          pipe         pipe         pipe
```

**Características principais:**

- **Unidirecionalidade**: Dados fluem em uma única direção
- **Independência**: Cada filtro opera de forma isolada
- **Transformação incremental**: Cada estágio modifica o dado progressivamente
- **Composabilidade**: Filtros podem ser reordenados ou substituídos

### Componentes Principais

#### Filtros (Filters)

São os componentes de processamento. Cada filtro:
- Recebe dados de entrada
- Processa/transforma esses dados
- Produz dados de saída

```go
type Filter interface {
    Process(input Data) (output Data, error)
}
```

#### Canais (Pipes)

São os conectores entre filtros. Características:
- **Unidirecionais**: Dados fluem em uma direção
- **Síncronos ou Assíncronos**: Dependendo da implementação
- **Buffered ou Unbuffered**: Podem ter capacidade de armazenamento

| Implementação | Tipo de Canal |
|---------------|---------------|
| Monolítico    | Go channels   |
| Distribuído   | Kafka topics  |

### Tipos de Filtros

Segundo Richards & Ford em "Fundamentals of Software Architecture", existem 4 tipos principais de filtros:

| Tipo | Descrição | Exemplo neste projeto |
|------|-----------|----------------------|
| **Producer** | Ponto de entrada. Gera ou recebe dados iniciais | Gera/recebe alarmes brutos |
| **Transformer** | Modifica ou enriquece os dados | Adiciona severidade, categoria, prioridade |
| **Tester** | Valida dados, podendo descartar inválidos | Valida campos obrigatórios |
| **Consumer** | Ponto de saída. Persiste ou notifica | Salva no banco/arquivo |

```
┌──────────┐    ┌────────┐    ┌─────────────┐    ┌──────────┐
│ PRODUCER │───▶│ TESTER │───▶│ TRANSFORMER │───▶│ CONSUMER │
└──────────┘    └────────┘    └─────────────┘    └──────────┘
   Gera           Valida        Enriquece         Persiste
```

### Monolítico vs Distribuído

Embora Richards & Ford classifiquem Pipeline como uma arquitetura **monolítica**, é comum encontrar implementações **distribuídas** usando message brokers.

#### Pipeline Monolítico

```
┌─────────────────────────────────────────────────────────────┐
│                     PROCESSO ÚNICO                          │
│                                                             │
│  ┌──────────┐   ┌───────────┐   ┌─────────────┐   ┌──────┐ │
│  │ Producer │──▶│ Validator │──▶│ Transformer │──▶│ Save │ │
│  └──────────┘   └───────────┘   └─────────────┘   └──────┘ │
│       │              │               │               │      │
│       └──────────────┴───────────────┴───────────────┘      │
│                    Go Channels                              │
└─────────────────────────────────────────────────────────────┘
```

**Características:**
- Todos os filtros no mesmo processo
- Comunicação via memória (channels)
- Baixa latência
- Deploy único
- Escala como unidade

#### Pipeline Distribuído

```
┌──────────┐      ┌───────────┐      ┌─────────────┐      ┌──────────┐
│ Producer │      │ Validator │      │ Transformer │      │ Consumer │
│ Service  │      │ Service   │      │ Service     │      │ Service  │
└────┬─────┘      └─────┬─────┘      └──────┬──────┘      └────┬─────┘
     │                  │                   │                  │
     │    ┌─────────────┴───────────────────┴──────────────────┘
     │    │
┌────▼────▼────────────────────────────────────────────────────────┐
│                         KAFKA BROKER                             │
│  ┌──────────────┐  ┌──────────────────┐  ┌─────────────────┐    │
│  │ alarms.raw   │  │ alarms.validated │  │ alarms.enriched │    │
│  └──────────────┘  └──────────────────┘  └─────────────────┘    │
└──────────────────────────────────────────────────────────────────┘
```

**Características:**
- Cada filtro é um serviço independente
- Comunicação via Kafka (ou outro broker)
- Maior latência (rede + serialização)
- Deploy independente
- Escala por filtro

---

## Este Projeto

### Caso de Uso: Sistema de Alarmes

Este laboratório implementa um **sistema de processamento de alarmes** com o seguinte fluxo:

```
ALARME BRUTO ──▶ VALIDAÇÃO ──▶ ENRIQUECIMENTO ──▶ PERSISTÊNCIA
```

1. **Producer**: Gera/recebe alarmes com dados básicos (source, message)
2. **Validator**: Valida campos obrigatórios e regras de negócio
3. **Transformer**: Enriquece com severidade, categoria, prioridade e tags
4. **Consumer**: Persiste em arquivo e exibe na tela

#### Estrutura do Alarme

```go
type Alarm struct {
    // Dados iniciais (Producer)
    ID        string
    Source    string    // sensor, api, monitor, agent, system
    Message   string
    Timestamp time.Time

    // Dados de validação (Validator)
    IsValid          bool
    ValidationErrors []string

    // Dados enriquecidos (Transformer)
    Severity Severity  // LOW, MEDIUM, HIGH, CRITICAL
    Category Category  // SECURITY, PERFORMANCE, AVAILABILITY, COMPLIANCE
    Priority int       // 1-10
    Tags     []string

    // Dados de persistência (Consumer)
    ProcessedAt *time.Time
    StoredIn    string
}
```

### Estrutura do Projeto

```
arquitetura-de-pipeline/
├── README.md
├── Makefile
├── go.mod
│
├── pkg/                          # Código compartilhado
│   ├── domain/
│   │   └── alarm.go              # Entidade Alarm
│   ├── filters/
│   │   ├── filter.go             # Interface Filter
│   │   ├── producer.go           # Filtro produtor
│   │   ├── validator.go          # Filtro validador
│   │   ├── transformer.go        # Filtro transformador
│   │   └── consumer.go           # Filtro consumidor
│   └── kafka/
│       └── kafka.go              # Wrapper Kafka
│
├── monolith/                     # Implementação monolítica
│   ├── main.go
│   └── pipeline/
│       └── pipeline.go           # Orquestração do pipeline
│
└── distributed/                  # Implementação distribuída
    ├── docker-compose.yml
    ├── Dockerfile
    ├── producer/
    │   └── main.go               # Serviço Producer
    ├── validator/
    │   └── main.go               # Serviço Validator
    ├── transformer/
    │   └── main.go               # Serviço Transformer
    └── consumer/
        └── main.go               # Serviço Consumer
```

---

## Como Executar

### Pré-requisitos

- Go 1.22+
- Docker e Docker Compose (para pipeline distribuído)
- Make (opcional, mas recomendado)

### Instalação

```bash
# Clone o repositório
cd arquitetura-de-pipeline

# Instale as dependências
make deps
# ou
go mod download
```

### Pipeline Monolítico

O pipeline monolítico roda em um único processo:

```bash
make run-monolith
# ou
go run ./monolith
```

**Saída esperada:**

```
════════════════════════════════════════════════════════════════
       PIPELINE ARCHITECTURE - MONOLITHIC IMPLEMENTATION
════════════════════════════════════════════════════════════════

🚀 Starting Monolithic Pipeline...

Pipeline Architecture:
┌──────────┐    ┌───────────┐    ┌─────────────┐    ┌──────────┐
│ Producer │───▶│ Validator │───▶│ Transformer │───▶│ Consumer │
└──────────┘    └───────────┘    └─────────────┘    └──────────┘

📥 Submitting alarms to the pipeline...

══════════════════════════════════════════════════════════════
  ALARM PROCESSED
══════════════════════════════════════════════════════════════
  ID:         abc-123-def
  Source:     sensor
  Message:    CPU usage critical: 98% on server-01
  Valid:      true
  Severity:   CRITICAL
  Category:   PERFORMANCE
  Priority:   10/10
  Tags:       [source:sensor cpu]
══════════════════════════════════════════════════════════════
```

### Pipeline Distribuído

#### Opção 1: Docker Compose (Recomendado)

Sobe toda a infraestrutura e serviços:

```bash
make run-distributed
# ou
cd distributed && docker-compose up --build
```

Acesse o Kafka UI em: http://localhost:8080

#### Opção 2: Execução Local

Para desenvolvimento, você pode executar cada serviço manualmente:

```bash
# 1. Suba a infraestrutura Kafka
make infra-up

# 2. Em terminais separados, execute cada serviço:

# Terminal 1 - Consumer (execute primeiro para ver os resultados)
make run-consumer

# Terminal 2 - Transformer
make run-transformer

# Terminal 3 - Validator
make run-validator

# Terminal 4 - Producer (execute por último)
make run-producer
```

#### Kafka UI

Com o docker-compose rodando, acesse http://localhost:8080 para visualizar:

- Tópicos criados (`alarms.raw`, `alarms.validated`, `alarms.enriched`)
- Mensagens em cada tópico
- Consumer groups
- Métricas

### Limpeza

```bash
# Para a infraestrutura
make infra-down

# Remove arquivos gerados
make clean
```

---

## Análise Comparativa

| Aspecto | Monolítico | Distribuído |
|---------|------------|-------------|
| **Latência** | ~microsegundos | ~milissegundos |
| **Throughput** | Limitado ao processo | Escalável por filtro |
| **Resiliência** | Falha total | Falha parcial + replay |
| **Complexidade** | Baixa | Alta |
| **Deploy** | Único | Independente por serviço |
| **Debug** | Simples | Distributed tracing necessário |
| **Custo** | Menor | Maior (infra Kafka) |

### Quando usar cada abordagem?

**Use Monolítico quando:**
- Volume de dados é baixo/médio
- Latência é crítica
- Time pequeno
- Simplicidade é prioridade

**Use Distribuído quando:**
- Alto volume de dados
- Precisa escalar filtros independentemente
- Resiliência é crítica (replay de mensagens)
- Times diferentes mantêm diferentes filtros

---

## Referências

1. **Richards, M., & Ford, N.** (2020). *Fundamentals of Software Architecture*. O'Reilly Media.
   - Capítulo sobre Pipeline Architecture

2. **Garlan, D., & Shaw, M.** (1994). *An Introduction to Software Architecture*.
   - Descrição original do estilo Pipe-and-Filter

3. **Kafka Documentation**
   - https://kafka.apache.org/documentation/

---

## Licença

Este projeto é um laboratório educacional. Sinta-se livre para usar, modificar e distribuir.
