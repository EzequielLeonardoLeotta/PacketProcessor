# PacketProcessor — Documentación Técnica

## Descripción

El programa obtiene bloques de datos desde un endpoint con throttling, los parsea,
valida checksums, reintenta los inválidos y ensambla el texto final ordenado por PacketId.

---

## Configuración

Todos los parámetros de conexión viven en `appsettings.json`:

La clase `ApiSettings` mapea esta sección de forma tipada.

---

## Arquitectura

### Estructura del proyecto

```
PacketProcessor/
├── src/
│   ├── appsettings.json                ← BaseUrl, UserId, timeouts
│   ├── Configuration/
│   │   └── ApiSettings.cs              ← clase tipada mapeada desde appsettings.json
│   ├── Program.cs                      ← punto de entrada, carga config, arranca orquestador
│   ├── PacketOrchestrator.cs           ← coordinación de hilos, throttle y canal
│   ├── ApiClient.cs                    ← llamadas HTTP (restart, get, retry, ack)
│   ├── PacketParser.cs                 ← parseo binario del bloque
│   ├── Packet.cs                       ← modelo del paquete + cálculo de checksum
│   └── PacketProcessor.csproj
└── docs/
    └── README.md
```

---

## Cómo ejecutar

```bash
# Requiere .NET 10 SDK
cd src
dotnet run
```

Para depurar sin reiniciar el servidor (mantiene el estado entre ejecuciones):

```csharp
// En Program.cs, cambiar:
var finalText = await orchestrator.RunAsync(restart: false);
```

---

