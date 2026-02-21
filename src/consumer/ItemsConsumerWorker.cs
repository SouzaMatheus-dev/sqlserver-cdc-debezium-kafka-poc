using System.Text.Json;
using Confluent.Kafka;

namespace KFK.Conector.SQL.Consumer;

public class ItemsConsumerWorker : BackgroundService
{
    private const string Topic = "cdc.appdb.dbo.Items";
    private const string GroupId = "items-consumer";
    private const string BootstrapServers = "localhost:9092";

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await WaitForTopicAsync(stoppingToken);

        var config = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = GroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = true
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config)
            .SetPartitionsAssignedHandler((c, partitions) =>
            {
                Console.WriteLine($"Partições atribuídas: [{string.Join(", ", partitions)}]");
                foreach (var p in partitions)
                {
                    c.Seek(new TopicPartitionOffset(p, Offset.Beginning));
                    Console.WriteLine($"  Seek to beginning: {p}");
                }
            })
            .Build();

        // Assign explícito com offset 0 para garantir leitura desde o início (evita offset commitado à frente)
        var tp = new TopicPartition(Topic, 0);
        consumer.Assign(new TopicPartitionOffset(tp, Offset.Beginning));
        Console.WriteLine($"Inscrito no tópico {Topic} (partição 0, offset 0). Aguardando eventos...");

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(TimeSpan.FromSeconds(5));
                    if (result is null)
                        continue;

                    var json = result.Message.Value;
                    LogEvent(json);
                }
                catch (KafkaException ex)
                {
                    if (ex.Error.Code == ErrorCode.UnknownTopicOrPart || ex.Error.Code == ErrorCode.Local_UnknownTopic || ex.Error.Code == ErrorCode.Local_UnknownPartition)
                    {
                        Console.WriteLine("Tópico/partição ainda não disponível. Reconectando em 10s...");
                        await Task.Delay(10_000, stoppingToken);
                    }
                    else
                    {
                        Console.WriteLine($"Erro ao consumir: {ex.Error.Reason}");
                    }
                }
            }
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>
    /// Aguarda o tópico ser criado pelo Debezium (no primeiro snapshot ou ao receber mudanças).
    /// </summary>
    private static async Task WaitForTopicAsync(CancellationToken stoppingToken)
    {
        var config = new AdminClientConfig { BootstrapServers = BootstrapServers };
        using var admin = new AdminClientBuilder(config).Build();

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var meta = admin.GetMetadata(TimeSpan.FromSeconds(10));
                if (meta.Topics.Exists(t => t.Topic == Topic))
                {
                    Console.WriteLine($"Tópico {Topic} encontrado.");
                    return;
                }
            }
            catch (KafkaException)
            {
                // Broker pode ainda não estar pronto
            }

            Console.WriteLine($"Aguardando tópico {Topic} (criado pelo Debezium no primeiro snapshot)...");
            await Task.Delay(10_000, stoppingToken);
        }
    }

    private static void LogEvent(string json)
    {
        try
        {
            var options = new JsonSerializerOptions { PropertyNameCaseInsensitive = true };
            var envelope = DeserializeDebeziumEvent(json, options);
            if (envelope is null)
            {
                Console.WriteLine("[CDC] Evento não pôde ser deserializado (raw abaixo).");
                Console.WriteLine(json);
                return;
            }

            var opLabel = envelope.Op switch
            {
                "c" => "INSERT (registro criado)",
                "u" => "UPDATE (registro atualizado)",
                "d" => "DELETE (registro removido)",
                "r" => "READ (snapshot inicial)",
                _ => $"op={envelope.Op}"
            };

            var tsMs = envelope.Source?.TsMs;
            var momento = tsMs.HasValue
                ? DateTimeOffset.FromUnixTimeMilliseconds(tsMs.Value).ToLocalTime().ToString("dd/MM/yyyy HH:mm:ss.fff")
                : "—";

            Console.WriteLine();
            Console.WriteLine("┌─────────────────────────────────────────────────────────────────");
            Console.WriteLine("│ EVENTO CDC RECEBIDO (Debezium → Kafka → Consumer)");
            Console.WriteLine("├─────────────────────────────────────────────────────────────────");
            Console.WriteLine($"│ Operação ..............: {opLabel}");
            Console.WriteLine($"│ Momento (source.ts_ms) : {momento}{(tsMs.HasValue ? $"  (epoch ms: {tsMs})" : "")}");
            Console.WriteLine("├─────────────────────────────────────────────────────────────────");
            Console.WriteLine("│ Estado ANTERIOR (before) — linha no banco antes da mudança:");
            if (envelope.Before is null)
                Console.WriteLine("│   (null — não havia linha, ex.: INSERT)");
            else
                EscreverLinha(envelope.Before);
            Console.WriteLine("├─────────────────────────────────────────────────────────────────");
            Console.WriteLine("│ Estado NOVO (after) — linha no banco depois da mudança:");
            if (envelope.After is null)
                Console.WriteLine("│   (null — linha removida, ex.: DELETE)");
            else
                EscreverLinha(envelope.After);
            Console.WriteLine("└─────────────────────────────────────────────────────────────────");
            Console.WriteLine();
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[CDC] Erro ao tratar evento: {ex.Message}");
            Console.WriteLine(json);
        }
    }

    private static void EscreverLinha(ItemRow row)
    {
        var updatedAt = FormatUpdatedAt(row.UpdatedAt);
        Console.WriteLine($"│   Id ...........: {row.Id}");
        Console.WriteLine($"│   Name .........: {row.Name}");
        Console.WriteLine($"│   Status .......: {row.Status}");
        Console.WriteLine($"│   UpdatedAt ....: {updatedAt}");
    }

    /// <summary>Converte UpdatedAt (epoch nanos do Debezium ou string) para exibição.</summary>
    private static string FormatUpdatedAt(object? updatedAt)
    {
        if (updatedAt is null) return "—";
        long nanos = updatedAt switch
        {
            long l => l,
            int i => i,
            JsonElement je when je.ValueKind == JsonValueKind.Number && je.TryGetInt64(out var n) => n,
            string s when long.TryParse(s, out var n) => n,
            _ => 0
        };
        if (nanos == 0) return updatedAt.ToString() ?? "—";
        var ms = nanos / 1_000_000;
        return DateTimeOffset.FromUnixTimeMilliseconds(ms).ToLocalTime().ToString("dd/MM/yyyy HH:mm:ss.fff");
    }

    /// <summary>
    /// Deserializa o evento Debezium. Suporta dois formatos:
    /// 1) { "schema", "payload": { "op", "source", "before", "after" } } - formato com schema (padrão Kafka Connect JsonConverter)
    /// 2) { "op", "source", "before", "after" } - envelope direto
    /// </summary>
    private static DebeziumEnvelope? DeserializeDebeziumEvent(string json, JsonSerializerOptions options)
    {
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        if (root.TryGetProperty("payload", out var payloadEl))
            return JsonSerializer.Deserialize<DebeziumEnvelope>(payloadEl.GetRawText(), options);
        return JsonSerializer.Deserialize<DebeziumEnvelope>(json, options);
    }
}

/// <summary>
/// Contrato do JSON que o Debezium publica no tópico (envelope CDC).
/// Formato: { "op", "source": { "ts_ms", ... }, "before", "after" }.
/// </summary>
public class DebeziumEnvelope
{
    [System.Text.Json.Serialization.JsonPropertyName("op")]
    public string? Op { get; set; }

    [System.Text.Json.Serialization.JsonPropertyName("source")]
    public DebeziumSource? Source { get; set; }

    [System.Text.Json.Serialization.JsonPropertyName("before")]
    public ItemRow? Before { get; set; }

    [System.Text.Json.Serialization.JsonPropertyName("after")]
    public ItemRow? After { get; set; }
}

public class DebeziumSource
{
    [System.Text.Json.Serialization.JsonPropertyName("ts_ms")]
    public long? TsMs { get; set; }
}

/// <summary>Linha da tabela dbo.Items (before/after no envelope).</summary>
/// <remarks>UpdatedAt vem como int64 (nanossegundos) no Debezium; aceitamos também string para compatibilidade.</remarks>
public class ItemRow
{
    public string? Id { get; set; }
    public string? Name { get; set; }
    public string? Status { get; set; }

    /// <summary>Epoch em nanossegundos (Debezium) ou string. Usar FormatUpdatedAt para exibir.</summary>
    [System.Text.Json.Serialization.JsonConverter(typeof(UpdatedAtConverter))]
    public object? UpdatedAt { get; set; }
}

/// <summary>Permite UpdatedAt como número (int64 nanos) ou string no JSON.</summary>
internal sealed class UpdatedAtConverter : System.Text.Json.Serialization.JsonConverter<object?>
{
    public override object? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        return reader.TokenType switch
        {
            JsonTokenType.Number when reader.TryGetInt64(out var n) => n,
            JsonTokenType.String => reader.GetString(),
            JsonTokenType.Null => null,
            _ => reader.GetString()
        };
    }

    public override void Write(Utf8JsonWriter writer, object? value, JsonSerializerOptions options) =>
        throw new NotSupportedException();
}
