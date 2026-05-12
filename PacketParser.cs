namespace PacketProcessor;

/// <summary>
/// Parsea el bloque de bytes devuelto por /get-next-packet.
/// Un bloque puede contener entre 2 y 4 paquetes concatenados.
/// </summary>
public static class PacketParser
{
    private const int HeaderSize = 6; // 4 (id) + 1 (length) + 1 (checksum)

    public static IEnumerable<Packet> ParseBlock(byte[] block)
    {
        int offset = 0;

        while (offset + HeaderSize <= block.Length)
        {
            int packetId = block[offset]
                         | (block[offset + 1] << 8)
                         | (block[offset + 2] << 16)
                         | (block[offset + 3] << 24);

            byte length   = block[offset + 4];
            byte checksum = block[offset + 5];

            int payloadStart = offset + HeaderSize;
            int payloadEnd   = payloadStart + length;

            if (payloadEnd > block.Length)
                break; // bloque truncado, descartamos el resto

            var payload = block[payloadStart..payloadEnd];

            yield return new Packet
            {
                PacketId         = packetId,
                Payload          = payload,
                ReceivedChecksum = checksum
            };

            offset = payloadEnd;
        }
    }
}
