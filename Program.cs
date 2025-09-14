using SignalrThreadedApp;

var builder = WebApplication.CreateBuilder(args);

// SignalR
builder.Services.AddSignalR();
// Controllers
builder.Services.AddControllers();
// Logging
builder.Logging.ClearProviders();
builder.Logging.AddConsole();
// Register our WorkQueue as a singleton (shared across controllers)
builder.Services.AddSingleton(provider =>
{
    var logger = provider.GetRequiredService<ILogger<WorkQueue>>();
    return new WorkQueue(workerCount: 10, maxQueueSize: 100_000, logger);
});

var app = builder.Build();

app.UseStaticFiles();
app.MapControllers();
app.MapHub<ResponseHub>("/responses");

app.Run();

