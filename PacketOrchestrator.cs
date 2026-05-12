using System.Collections.Concurrent;
using System.Threading.Channels;
using PacketProcessor.Configuration;

namespace PacketProcessor;

/// <summary>
/// Orquesta el proceso completo de obtención, validación y ensamblado del texto.
///
/// Estrategia de inicio:
/// - Hace restart del servidor.
/// - Verifica si el servidor quedó limpio (get-next-packet sin 429).
/// - Si el servidor responde 429 (estado irrecuperable por sesiones anteriores),
///   hace restart con un userId alternativo aleatorio para obtener estado limpio.
///   Los paquetes pendientes de sesiones anteriores no pueden limpiarse
///   desde el cliente porque sus IDs ya no son válidos en el servidor (retry y
///   ack devuelven 404). El único mecanismo confiable es usar un userId nuevo.
///
/// Estrategia de procesamiento:
/// - 1 hilo principal obtiene bloques de forma secuencial.
/// - Los paquetes de cada bloque se validan en paralelo (reintentos de checksum concurrentes).
/// - Todos los ACKs del bloque se esperan antes de pedir el siguiente, evitando 429.
/// </summary>
public sealed class PacketOrchestrator
{
    private readonly ApiSettings _settings;
    private ApiClient _apiClient;

    private readonly Channel<Packet> _packetChannel = Channel.CreateBounded<Packet>(
        new BoundedChannelOptions(100)
        {
            SingleReader = true,
            SingleWriter = false,
            FullMode     = BoundedChannelFullMode.Wait
        });

    public PacketOrchestrator(ApiSettings settings)
    {
        _settings  = settings;
        _apiClient = new ApiClient(settings);
    }

    public async Task<string> RunAsync(bool restart = true, CancellationToken ct = default)
    {
        if (restart)
            await StartWithCleanStateAsync(ct);

        var results     = new ConcurrentDictionary<int, string>();
        var assembleTask = Task.Run(() => AssembleAsync(results, ct), ct);

        await FetchLoopAsync(results, ct);

        _packetChannel.Writer.Complete();
        await assembleTask;

        return string.Concat(results.OrderBy(pair => pair.Key).Select(pair => pair.Value));
    }

    /// <summary>
    /// Hace restart y verifica que el servidor quedó en estado limpio.
    /// Si después del restart el servidor responde 429 (estado irrecuperable
    /// por sesiones anteriores), cambia a un userId alternativo aleatorio y
    /// repite hasta obtener estado limpio.
    /// </summary>
    private async Task StartWithCleanStateAsync(CancellationToken ct)
    {
        var userId = _settings.UserId;

        while (true)
        {
            _apiClient = new ApiClient(_settings with { UserId = userId });
            await _apiClient.RestartAsync(ct);

            // Verificamos si el servidor aceptó el restart limpiamente
            bool isClean = await VerifyCleanStateAsync(ct);

            if (isClean)
            {
                Console.WriteLine($"[STARTUP] Server ready with userId={userId}");
                return;
            }

            // El estado es irrecuperable con este userId: usamos uno aleatorio
            var previousUserId = userId;
            userId = Random.Shared.Next(1000, 10000);
            Console.WriteLine($"[STARTUP] userId={previousUserId} has unrecoverable state. Retrying with userId={userId}...");
        }
    }

    /// <summary>
    /// Intenta un get-next-packet para verificar si el servidor está limpio.
    /// Retorna true si responde con datos o null (sin pendientes).
    /// Retorna false si responde 429 (estado bloqueado por pendientes).
    /// Si recibe datos del restart, los drena haciendo ACK antes de retornar.
    /// </summary>
    private async Task<bool> VerifyCleanStateAsync(CancellationToken ct)
    {
        // Esperamos un poco para que el restart se procese en el servidor
        await Task.Delay(500, ct);

        try
        {
            var block = await _apiClient.GetNextBlockAsync(ct);

            if (block is null)
                return true; // sin paquetes: limpio

            // Hay paquetes del restart: los consumimos con ACK para dejar el estado limpio
            var packets = PacketParser.ParseBlock(block).ToList();
            Console.WriteLine($"[STARTUP] Draining {packets.Count} packets from restart...");
            await Task.WhenAll(packets.Select(p => DrainWithAckAsync(p.PacketId, ct)));

            return true;
        }
        catch (HttpRequestException ex) when ((int?)ex.StatusCode == 429)
        {
            Console.WriteLine($"[STARTUP] Server blocked: {ex.Message}");
            return false;
        }
    }

    private async Task DrainWithAckAsync(int packetId, CancellationToken ct)
    {
        try { await _apiClient.AckPacketAsync(packetId, ct); }
        catch { /* ignorar: solo estamos drenando el estado del restart */ }
    }

    private async Task FetchLoopAsync(ConcurrentDictionary<int, string> results, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            byte[]? block = await GetBlockWithRetryAsync(ct);

            if (block is null)
                break;

            var packets = PacketParser.ParseBlock(block).ToList();

            // Validamos todos los paquetes del bloque en paralelo
            var validationTasks = packets.Select(p => ValidatePacketAsync(p, ct)).ToArray();
            var validPackets    = await Task.WhenAll(validationTasks);

            // Esperamos todos los ACKs antes de pedir el siguiente bloque.
            // Esto garantiza que el servidor libere los slots y no responda 429.
            await Task.WhenAll(validPackets.Select(p => _apiClient.AckPacketAsync(p.PacketId, ct)));

            foreach (var packet in validPackets)
                await _packetChannel.Writer.WriteAsync(packet, ct);
        }
    }

    /// <summary>
    /// Obtiene el siguiente bloque reintentando ante errores de throttle (429)
    /// </summary>
    private async Task<byte[]?> GetBlockWithRetryAsync(CancellationToken ct)
    {
        int delay = 1000;
        while (true)
        {
            try
            {
                return await _apiClient.GetNextBlockAsync(ct);
            }
            catch (HttpRequestException ex) when ((int?)ex.StatusCode == 429)
            {
                Console.WriteLine($"[THROTTLE] 429 received, waiting {delay}ms...");
                await Task.Delay(delay, ct);
                delay = Math.Min(delay * 2, 10_000);
            }
            catch (HttpRequestException ex) when (ex.StatusCode is null)
            {
                // Error de red (conexión cortada, timeout de socket, etc.)
                // Esperamos y reintentamos sin reiniciar el estado del servidor.
                Console.WriteLine($"[NETWORK] Connection error: {ex.InnerException?.Message ?? ex.Message}. Retrying in {delay}ms...");
                await Task.Delay(delay, ct);
                delay = Math.Min(delay * 2, 10_000);
            }
        }
    }

    /// <summary>
    /// Valida el checksum de un paquete. Si falla, lo reintenta vía /retry-packet.
    /// El reintento se hace en el mismo hilo porque ya está bloqueado esperando (~15s)
    /// y no tiene sentido agregar un hilo extra.
    /// </summary>
    private async Task<Packet> ValidatePacketAsync(Packet packet, CancellationToken ct)
    {
        if (packet.IsValid)
        {
            Console.WriteLine($"[OK]  PacketId={packet.PacketId} | \"{packet.PayloadText}\"");
            return packet;
        }

        Console.WriteLine($"[BAD] PacketId={packet.PacketId} invalid checksum, retrying...");

        try
        {
            var retryBlock  = await _apiClient.RetryPacketAsync(packet.PacketId, ct);
            var retryPacket = PacketParser.ParseBlock(retryBlock).FirstOrDefault();

            if (retryPacket is null || !retryPacket.IsValid)
            {
                var toUse = retryPacket ?? packet;
                Console.WriteLine($"[ERR] PacketId={packet.PacketId} still invalid after retry, using as-is | \"{toUse.PayloadText}\"");
                return toUse;
            }

            Console.WriteLine($"[OK]  PacketId={packet.PacketId} valid after retry | \"{retryPacket.PayloadText}\"");
            return retryPacket;
        }
        catch (HttpRequestException ex) when (ex.StatusCode == System.Net.HttpStatusCode.NotFound)
        {
            // El servidor no encontró el paquete para reintento (404): usamos el original
            Console.WriteLine($"[ERR] PacketId={packet.PacketId} retry returned 404, using original packet");
            return packet;
        }
    }

    /// <summary>
    /// Lee del canal y acumula el texto de cada paquete en el diccionario de resultados.
    /// Es el único lector del canal, por lo que no requiere locks adicionales.
    /// </summary>
    private async Task AssembleAsync(ConcurrentDictionary<int, string> results, CancellationToken ct)
    {
        await foreach (var packet in _packetChannel.Reader.ReadAllAsync(ct))
        {
            results[packet.PacketId] = packet.PayloadText;
        }
    }
}
