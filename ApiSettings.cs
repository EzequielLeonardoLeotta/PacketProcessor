namespace PacketProcessor.Configuration;

/// <summary>
/// Configuración tipada mapeada desde appsettings.json, sección "Api".
/// </summary>
public sealed record ApiSettings
{
    public string BaseUrl { get; init; } = "";

    /// <summary>
    /// UserId a registrar en el servidor.
    /// </summary>
    public int UserId { get; init; } = 7531;

    /// <summary>Timeout para /get-next-packet y /ack-packet (segundos).</summary>
    public int NormalTimeoutSeconds { get; init; } = 10;

    /// <summary>Timeout para /retry-packet.</summary>
    public int RetryTimeoutSeconds { get; init; } = 30;
}
