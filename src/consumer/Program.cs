using KFK.Conector.SQL.Consumer;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.AddHostedService<ItemsConsumerWorker>();
var host = builder.Build();
host.Run();
