namespace PacketProcessor;

/// <summary>
/// Representa un paquete parseado del bloque binario recibido del servidor.
///
/// Formato binario por paquete:
///   PacketId  (4 bytes, int32 little-endian)
///   Length    (1 byte,  uint8)
///   Checksum  (1 byte,  uint8)
///   Payload   (Length bytes, texto UTF-8)
/// </summary>
public sealed class Packet
{
    public int PacketId { get; init; }
    public byte[] Payload { get; init; } = [];
    public byte ReceivedChecksum { get; init; }

    /// <summary>
    /// Checksum calculado como la suma de todos los bytes del payload.
    /// </summary>
    public byte CalculatedChecksum
    {
        get
        {
            byte sum = 0;
            foreach (var b in Payload)
                sum += b;
            return sum;
        }
    }

    public bool IsValid => CalculatedChecksum == ReceivedChecksum;

    public string PayloadText => System.Text.Encoding.UTF8.GetString(Payload);
}
