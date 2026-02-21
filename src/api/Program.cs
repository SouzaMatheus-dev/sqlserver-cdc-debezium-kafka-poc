using Microsoft.Data.SqlClient;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new() { Title = "Items API (CDC POC)", Version = "v1" });
});

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI(c => c.SwaggerEndpoint("/swagger/v1/swagger.json", "Items API v1"));

app.MapPost("/items", async (CreateItemRequest request, IConfiguration config) =>
{
    var id = Guid.NewGuid();
    var name = request.Name ?? "Item";
    var status = "created";
    var updatedAt = DateTime.UtcNow;

    var connStr = config.GetConnectionString("DefaultConnection")
        ?? "Server=localhost,1433;Database=appdb;User Id=sa;Password=YourStrong!Passw0rd;TrustServerCertificate=True;";

    await using var conn = new SqlConnection(connStr);
    await conn.OpenAsync();

    await using var cmd = new SqlCommand(
        "INSERT INTO dbo.Items (Id, Name, Status, UpdatedAt) VALUES (@Id, @Name, @Status, @UpdatedAt)",
        conn);
    cmd.Parameters.AddWithValue("@Id", id);
    cmd.Parameters.AddWithValue("@Name", name);
    cmd.Parameters.AddWithValue("@Status", status);
    cmd.Parameters.AddWithValue("@UpdatedAt", updatedAt);
    await cmd.ExecuteNonQueryAsync();

    return Results.Created($"/items/{id}", new { id });
});

app.MapPut("/items/{id:guid}", async (Guid id, UpdateItemRequest request, IConfiguration config) =>
{
    var connStr = config.GetConnectionString("DefaultConnection")
        ?? "Server=localhost,1433;Database=appdb;User Id=sa;Password=YourStrong!Passw0rd;TrustServerCertificate=True;";

    await using var conn = new SqlConnection(connStr);
    await conn.OpenAsync();

    await using var cmd = new SqlCommand(
        "UPDATE dbo.Items SET Name = @Name, Status = @Status, UpdatedAt = @UpdatedAt WHERE Id = @Id",
        conn);
    cmd.Parameters.AddWithValue("@Id", id);
    cmd.Parameters.AddWithValue("@Name", request.Name ?? "");
    cmd.Parameters.AddWithValue("@Status", request.Status ?? "updated");
    cmd.Parameters.AddWithValue("@UpdatedAt", DateTime.UtcNow);

    var rows = await cmd.ExecuteNonQueryAsync();
    if (rows == 0)
        return Results.NotFound();

    return Results.NoContent();
});

app.Run();

public record CreateItemRequest(string? Name);
public record UpdateItemRequest(string? Name, string? Status);
