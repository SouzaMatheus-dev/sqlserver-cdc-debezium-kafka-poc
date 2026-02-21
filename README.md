# POC: Change Data Capture (CDC) com SQL Server, Debezium e Apache Kafka

Prova de conceito que demonstra uma arquitetura **event-driven** em que a aplicação **não publica eventos diretamente no Kafka**: as mudanças no banco são capturadas via CDC e propagadas ao broker por um connector, desacoplando escrita transacional da publicação de eventos.

---

## Índice

- [Visão geral](#visão-geral)
- [Quando essa abordagem vale a pena](#quando-essa-abordagem-vale-a-pena)
- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Pré-requisitos](#pré-requisitos)
- [Passo a passo](#passo-a-passo)
- [Diagrama de sequência](#diagrama-de-sequência)
- [Formato do JSON (CDC)](#formato-do-json-cdc)
- [Tópicos Kafka](#tópicos-kafka)
- [Troubleshooting](#troubleshooting)
- [Critérios de aceite](#critérios-de-aceite)

---

## Visão geral

**Objetivo:** Comprovar que é possível levar eventos de mudança de dados (INSERT/UPDATE/DELETE) do SQL Server ao Kafka **sem que a API conheça o Kafka**. O fluxo é:

1. A **API** persiste no SQL Server (transação normal).
2. O **SQL Server CDC** registra a mudança em change tables.
3. O **Debezium SQL Server Connector** (Kafka Connect) lê o CDC e publica no Kafka.
4. **Consumers** (ex.: Worker .NET) consomem os eventos do tópico.

**Princípio:** *Single source of truth* no banco; o stream de eventos é uma **projeção** das mudanças, mantendo a API focada em regras de negócio e persistência, e o ecossistema event-driven alimentado de forma consistente e rastreável.

---

## Quando essa abordagem vale a pena

### Cenários em que faz sentido

| Cenário | Motivação |
|--------|-----------|
| **Integração com outros sistemas** | Múltiplos consumidores (analytics, cache, notificações, outro banco) precisam reagir às mudanças sem que a API chame cada um. |
| **API sem dependência de broker** | A equipe da API não quer (ou não pode) importar clientes Kafka, gerenciar conexões ou tratar falhas de publicação. |
| **Consistência baseada no banco** | O evento “existe” só depois que a transação commitou; não há risco de evento publicado e rollback em seguida. |
| **Auditoria e replay** | O log de mudanças fica no Kafka; é possível reprocessar ou rederivar estados. |
| **Legado + eventos** | Sistemas que já escrevem em SQL Server podem ganhar um stream de eventos sem reescrever a aplicação. |
| **CQRS / leituras eventualmente consistentes** | O banco é o write model; consumers atualizam caches, leituras ou outros stores. |

### Quando evitar ou avaliar com cuidado

| Situação | Observação |
|----------|------------|
| **Latência muito baixa (ms)** | CDC + Debezium + Kafka adicionam latência (segundos). Para respostas síncronas em tempo real, publicar da aplicação pode ser mais adequado. |
| **Volume altíssimo de writes** | CDC e Kafka Connect consomem recursos; é preciso dimensionar e monitorar (LSN, lag, partições). |
| **Poucos consumidores e fluxo simples** | Se só um sistema consome e a integração é trivial, polling ou chamada direta podem ser mais simples. |
| **SQL Server Express** | CDC não é suportado na edição Express; é necessário Standard/Enterprise/Developer. |
| **Operação do Kafka** | Exige conhecimento em Kafka, Kafka Connect e Debezium (configuração, monitoramento, troubleshooting). |

### Trade-offs resumidos

- **Vantagens:** API desacoplada do broker, consistência atrelada à transação, múltiplos consumidores, replay e auditoria via log.
- **Custos:** latência maior que publicação direta, mais componentes (CDC, Connect, Kafka), operação e observabilidade do pipeline.

Use esta POC para validar o padrão no seu contexto (volume, latência, equipe) antes de adotar em produção.

---

## Arquitetura

```mermaid
flowchart LR
    API["API .NET 8<br/><small>sem Kafka</small>"]
    SQL["SQL Server<br/><small>CDC ativo</small>"]
    CT["Change Tables<br/><small>cdc.dbo_*_CT</small>"]
    DZ["Debezium<br/>Connector"]
    KF["Kafka"]
    C["Consumer<br/>.NET 8"]

    API -->|"INSERT/UPDATE"| SQL
    SQL -->|"registra mudança"| CT
    CT -->|"lê alterações"| DZ
    DZ -->|"publica evento"| KF
    KF -->|"consome"| C
```

- **API:** apenas INSERT/UPDATE no SQL Server; nenhuma referência a Kafka.
- **SQL Server:** CDC habilitado no banco e na tabela; change tables populadas pelo Agent.
- **Debezium:** lê as change tables, serializa eventos (JSON) e publica no tópico configurado.
- **Kafka:** armazena o log de eventos; consumers assinam por group.id.
- **Consumer:** Worker .NET que lê do tópico e processa (nesta POC, log no console).

---

## Estrutura do repositório

```
/
├── docker/
│   ├── docker-compose.yml       # SQL Server, Zookeeper, Kafka, Kafka Connect (Debezium), Kafka UI
│   ├── init.sql                 # Cria appdb, tabela Items, habilita CDC
│   └── connectors/
│       ├── sqlserver-items-connector.json
│       └── sqlserver-items-connector-flattened.json   # opcional (SMT)
├── src/
│   ├── api/                     # Minimal API – somente escrita no banco
│   └── consumer/                # Worker – consome tópico cdc.appdb.dbo.Items
├── README.md
└── KFK-Conector-SQL.sln
```

---

## Pré-requisitos

- **Docker** e **Docker Compose**
- **.NET 8 SDK**
- Navegador (Swagger) ou **Postman** para chamar a API

---

## Passo a passo

### 1. Subir a infraestrutura

Na raiz do repositório:

```bash
cd docker
docker compose up -d
```

Aguarde os serviços ficarem healthy (cerca de 1–2 minutos). Confira com `docker compose ps`.

### 2. Inicializar o banco (CDC + tabela)

Execute o `init.sql` **uma vez** após o SQL Server estar disponível.

**PowerShell (raiz do repo):**

```powershell
Get-Content docker\init.sql | docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "YourStrong!Passw0rd" -C
```

Se o caminho do `sqlcmd` falhar, tente `/opt/mssql-tools/bin/sqlcmd`.

**Linux/macOS:**

```bash
docker exec -i sqlserver /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P 'YourStrong!Passw0rd' -C -i /init.sql
```

### 3. Registrar o connector Debezium

O registro é feito na **API do Kafka Connect** (porta 8083).

**Postman:** `POST` em `http://localhost:8083/connectors`, header `Content-Type: application/json`, body = conteúdo de `docker/connectors/sqlserver-items-connector.json`.

**Linha de comando (raiz do repo):**

```bash
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @docker/connectors/sqlserver-items-connector.json
```

**PowerShell:**

```powershell
Invoke-RestMethod -Uri http://localhost:8083/connectors -Method Post -ContentType "application/json" -InFile "docker/connectors/sqlserver-items-connector.json"
```

O Swagger em http://localhost:5000/swagger é da **API de Items**; o Kafka Connect não expõe Swagger — use Postman ou curl para o connector.

### 4. Rodar a API

```bash
cd src/api
dotnet run
```

A API fica em **http://localhost:5000**; **Swagger** em http://localhost:5000/swagger. Não há dependência de Kafka.

### 5. Rodar o consumer

Em outro terminal:

```bash
cd src/consumer
dotnet run
```

O consumer inscreve-se em **cdc.appdb.dbo.Items**. Se o tópico ainda não existir, ele aguarda (mensagem a cada 10s). No console: `op`, `before`, `after`, `source.ts_ms`.

### 6. Testar o fluxo

- **Swagger:** http://localhost:5000/swagger → POST `/items` (ex.: `{ "name": "Item 1" }`) → copiar `id` → PUT `/items/{id}` (ex.: `{ "name": "Item 1 atualizado", "status": "updated" }`).
- **Postman/curl:** POST em `http://localhost:5000/items` e PUT em `http://localhost:5000/items/{id}` com os mesmos bodies.

**Resultado esperado:** o consumer imprime eventos para o INSERT (op `c`) e para o UPDATE (op `u`). Nenhuma linha da API publica no Kafka.

---

## Diagrama de sequência

```mermaid
sequenceDiagram
    participant API as API .NET 8
    participant SQL as SQL Server
    participant CT as Change Tables (CDC)
    participant DZ as Debezium Connector
    participant KF as Kafka
    participant C as Consumer .NET 8

    API->>SQL: INSERT / UPDATE dbo.Items
    SQL->>SQL: Registra mudança (CDC)
    SQL->>CT: cdc.dbo_Items_CT
    DZ->>CT: Lê alterações
    DZ->>KF: Produz evento (tópico cdc.appdb.dbo.Items)
    C->>KF: Consome evento
    C->>C: Log op, before, after, source.ts_ms
```

---

## Formato do JSON (CDC)

O contrato do evento está definido no consumer pelas classes **DebeziumEnvelope**, **DebeziumSource** e **ItemRow** em `src/consumer/ItemsConsumerWorker.cs`:

- **Envelope:** `op` (c/u/d), `source` (ex.: `ts_ms`), `before`, `after`.
- **Linha (before/after):** `Id`, `Name`, `Status`, `UpdatedAt`.

O connector padrão usa o envelope completo. Para payload simplificado (apenas linha + `__op`, `__source_ts_ms`), use `docker/connectors/sqlserver-items-connector-flattened.json` e adapte o modelo no consumer se necessário.

---

## Tópicos Kafka

Nesta POC aparecem tópicos de três origens:

| Tópico | Origem | Função |
|--------|--------|--------|
| `__consumer_offsets` | Kafka | Offsets dos consumer groups (interno). |
| `connect-configs`, `connect-offsets`, `connect-status` | Kafka Connect | Configurações, offsets e status dos connectors. |
| `schema-changes.appdb` | Debezium | Histórico de schema do banco para o connector. |
| `cdc.appdb.dbo.Items` | Debezium | **Eventos de CDC da tabela Items** — é o tópico consumido pela aplicação. |

O único tópico “de negócio” é **cdc.appdb.dbo.Items**; os demais são de infraestrutura (Kafka e Kafka Connect/Debezium).

---

## Troubleshooting

### CDC não habilitado

- Execute o `init.sql` **depois** do SQL Server subir.
- Conferir: `SELECT name, is_cdc_enabled FROM sys.databases WHERE name = 'appdb';` (deve retornar `is_cdc_enabled = 1`).
- Tabela: `SELECT * FROM cdc.change_tables WHERE source_object_id = OBJECT_ID('dbo.Items');` deve retornar uma linha.

### SQL Server Agent

- CDC depende do Agent. No compose: `MSSQL_AGENT_ENABLED: "true"`. Em instalações próprias, use edição que suporte CDC (não Express).

### Connector falhando

- Logs: `docker logs kafka-connect`.
- Listar conectores: `curl -s http://localhost:8083/connectors`.
- Status: `curl -s http://localhost:8083/connectors/sqlserver-items-connector/status`.
- Validar: hostname `sqlserver`, porta 1433, usuário/senha e banco `appdb` no JSON do connector.

### "Creation of database schema history topic failed" / Timeout

- Use **schema.history.internal.kafka.bootstrap.servers**: **kafka:29092** (rede interna Docker).
- O serviço `kafka-init-topics` no compose cria `schema-changes.appdb` e `cdc.appdb.dbo.Items`. Se o connector foi criado antes, apague e registre de novo.

### Erro SSL / PKIX

- Inclua no connector **"database.encrypt": "false"** (já presente em `sqlserver-items-connector.json`). Apague o connector e registre novamente com o JSON atualizado.

### Tópico não criado / Consumer não recebe eventos / Consume() retorna null com mensagens no tópico

- **Causa comum:** o consumer group já **commitou o offset à frente** das mensagens (ex.: já leu as 2 mensagens em um run anterior e commitou offset 2). Nos próximos runs o consumer só lê a partir do offset 2 e não há mensagens novas → `Consume()` retorna null. No Kafka UI o **Consumer Lag** pode aparecer como **N/A** mesmo com mensagens no tópico.
- **Solução nesta POC:** o consumer usa **Assign** com **offset 0** (partição 0) em vez de só Subscribe + Seek, para garantir leitura desde o início e não depender do offset commitado do grupo. Reinicie o consumer e ele deve ler as mensagens existentes.
- O tópico **cdc.appdb.dbo.Items** é criado pelo Debezium no primeiro snapshot ou na primeira mudança. Confirme que o connector está RUNNING no Kafka UI.
- **KafkaException "Local: Unknown partition":** o consumer trata esse caso (catch de `KafkaException`) e reconecta em 10s.
