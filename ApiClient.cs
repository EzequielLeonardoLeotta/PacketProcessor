using System.Text.Json;
using PacketProcessor.Configuration;

namespace PacketProcessor;

public sealed class ApiClient
{
    private readonly HttpClient _normalClient;
    private readonly HttpClient _retryClient;
    private readonly int _userId;

    public ApiClient(ApiSettings settings)
    {
        _userId = settings.UserId;

        _normalClient = new HttpClient
        {
            BaseAddress = new Uri(settings.BaseUrl),
            Timeout     = TimeSpan.FromSeconds(settings.NormalTimeoutSeconds)
        };

        _retryClient = new HttpClient
        {
            BaseAddress = new Uri(settings.BaseUrl),
            Timeout     = TimeSpan.FromSeconds(settings.RetryTimeoutSeconds)
        };
    }

    public async Task RestartAsync(CancellationToken ct = default)
    {
        var response = await _normalClient.GetAsync($"challenge/restart?userId={_userId}", ct);
        response.EnsureSuccessStatusCode();
        Console.WriteLine($"[API] Restart OK (userId={_userId})");
    }

    /// <summary>
    /// Obtiene el próximo bloque de datos. Retorna null cuando no hay más paquetes.
    /// El servidor responde con JSON {"content":"base64"} que se decodifica aquí.
    /// Este endpoint tiene throttling: máximo 20 paquetes pendientes sin ACK.
    /// </summary>
    public async Task<byte[]?> GetNextBlockAsync(CancellationToken ct = default)
    {
        var response = await _normalClient.GetAsync("challenge/get-next-packet", ct);

        if (response.StatusCode == System.Net.HttpStatusCode.NoContent
            || response.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            return null;
        }

        if (!response.IsSuccessStatusCode)
        {
            var body = await response.Content.ReadAsStringAsync(ct);
            Console.WriteLine($"[API] Error {(int)response.StatusCode} on get-next-packet: {body}");
            throw new HttpRequestException($"Error {(int)response.StatusCode}", null, response.StatusCode);
        }

        return await DecodeContentAsync(response, ct);
    }

    /// <summary>
    /// Solicita el reenvío de un paquete con checksum inválido.
    /// Sin throttling, pero tarda aproximadamente 15 segundos en responder.
    /// Usa el cliente con timeout extendido.
    /// </summary>
    public async Task<byte[]> RetryPacketAsync(int packetId, CancellationToken ct = default)
    {
        Console.WriteLine($"[API] Retrying packetId={packetId}...");
        var response = await _retryClient.GetAsync($"challenge/retry-packet?packetId={packetId}", ct);
        response.EnsureSuccessStatusCode();
        return await DecodeContentAsync(response, ct);
    }

    /// <summary>
    /// Confirma la recepción correcta de un paquete (ACK).
    /// Libera un slot de throttling en el servidor.
    /// Un 404 indica que el paquete ya no existe en el servidor (expiró o fue procesado).
    /// </summary>
    public async Task AckPacketAsync(int packetId, CancellationToken ct = default)
    {
        var response = await _normalClient.GetAsync($"challenge/ack-packet?packetId={packetId}", ct);

        if (response.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            Console.WriteLine($"[API] ACK 404 packetId={packetId}, packet no longer exists on server");
            return;
        }

        response.EnsureSuccessStatusCode();
        Console.WriteLine($"[API] ACK packetId={packetId}");
    }

    /// <summary>
    /// Deserializa {"content":"base64"} y retorna los bytes del bloque binario.
    /// Aplica a todos los endpoints que devuelven datos de paquetes.
    /// </summary>
    private static async Task<byte[]> DecodeContentAsync(HttpResponseMessage response, CancellationToken ct)
    {
        var json = await response.Content.ReadAsStringAsync(ct);
        using var doc = JsonDocument.Parse(json);
        var base64 = doc.RootElement.GetProperty("content").GetString()
            ?? throw new InvalidOperationException("The 'content' field is empty in the server response.");
        return Convert.FromBase64String(base64);
    }
}
