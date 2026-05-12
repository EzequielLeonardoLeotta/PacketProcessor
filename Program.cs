using Microsoft.Extensions.Configuration;
using PacketProcessor;
using PacketProcessor.Configuration;

var config = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
    .Build();

var settings = config.GetSection("Api").Get<ApiSettings>()
    ?? throw new InvalidOperationException("Section 'Api' not found in appsettings.json");

Console.WriteLine("=== Packet Processor ===");
Console.WriteLine($"UserId   : {settings.UserId}");
Console.WriteLine("Starting...\n");

var orchestrator = new PacketOrchestrator(settings);
var finalText    = await orchestrator.RunAsync();

Console.WriteLine("\n=== Final Text ===");
Console.WriteLine(finalText);
