using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Security.Cryptography;

string? configuredKey = Environment.GetEnvironmentVariable("SCREENLINK_RELAY_KEY");
if (!RelayRoom.IsHexKey(configuredKey))
{
    Console.Error.WriteLine("Set SCREENLINK_RELAY_KEY to a randomly generated 64-character hexadecimal string.");
    return 1;
}

byte[] expectedKey = Convert.FromHexString(configuredKey!);
var rooms = new ConcurrentDictionary<string, RelayRoom>(StringComparer.OrdinalIgnoreCase);
using var slots = new SemaphoreSlim(16);
var builder = WebApplication.CreateBuilder(args);
builder.Logging.AddFilter("Microsoft.AspNetCore.Hosting.Diagnostics", LogLevel.Warning);
var app = builder.Build();
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(20) });
app.MapGet("/", () => "ScreenLink relay");
app.MapGet("/share", async (HttpContext context) =>
{
    string roomId = context.Request.Headers["X-ScreenLink-Room"].ToString();
    string key = context.Request.Headers["X-ScreenLink-Key"].ToString();
    if (!context.WebSockets.IsWebSocketRequest || !RelayRoom.IsHexKey(roomId))
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    if (!RelayRoom.IsHexKey(key) || !CryptographicOperations.FixedTimeEquals(Convert.FromHexString(key), expectedKey))
    {
        context.Response.StatusCode = StatusCodes.Status403Forbidden;
        return;
    }

    if (!slots.Wait(0))
    {
        context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
        return;
    }

    try
    {
        var room = new RelayRoom();
        if (!rooms.TryAdd(roomId, room))
        {
            context.Response.StatusCode = StatusCodes.Status409Conflict;
            return;
        }

        try
        {
            using WebSocket host = await context.WebSockets.AcceptWebSocketAsync();
            using var waiting = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
            waiting.CancelAfter(TimeSpan.FromMinutes(10));
            var buffer = new byte[32 * 1024];
            using var hostReadStop = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted);
            Task<ValueWebSocketReceiveResult> hostRead = host.ReceiveAsync(buffer.AsMemory(), hostReadStop.Token).AsTask();
            try
            {
                Task<RelayPeer> pairing = room.Viewer.Task.WaitAsync(waiting.Token);
                if (await Task.WhenAny(pairing, hostRead) == hostRead) return;
                RelayPeer viewer = await pairing;
                rooms.TryRemove(roomId, out _);

                using var session = CancellationTokenSource.CreateLinkedTokenSource(context.RequestAborted, viewer.Disconnected);
                await host.SendAsync(new byte[] { 1 }.AsMemory(), WebSocketMessageType.Binary, true, session.Token);
                Task upload = RelayRoom.Forward(host, viewer.Socket, session.Token, buffer, hostRead);
                Task download = RelayRoom.Forward(viewer.Socket, host, session.Token);
                await Task.WhenAny(upload, download);
                await session.CancelAsync();
                await Task.WhenAll(upload, download);
            }
            finally
            {
                await hostReadStop.CancelAsync();
                try { await hostRead; }
                catch (Exception error) when (error is OperationCanceledException or WebSocketException or IOException) { }
            }
        }
        catch (Exception error) when (error is OperationCanceledException or WebSocketException or IOException) { }
        finally
        {
            rooms.TryRemove(new KeyValuePair<string, RelayRoom>(roomId, room));
            room.Finished.TrySetResult();
        }
    }
    finally { slots.Release(); }
});

app.MapGet("/join", async (HttpContext context) =>
{
    string roomId = context.Request.Headers["X-ScreenLink-Room"].ToString();
    if (!context.WebSockets.IsWebSocketRequest || !RelayRoom.IsHexKey(roomId) ||
        !rooms.TryGetValue(roomId, out RelayRoom? room) || !room.Claim())
    {
        context.Response.StatusCode = StatusCodes.Status404NotFound;
        return;
    }

    try
    {
        using WebSocket viewer = await context.WebSockets.AcceptWebSocketAsync();
        room.Viewer.TrySetResult(new RelayPeer(viewer, context.RequestAborted));
        await room.Finished.Task;
    }
    catch (Exception error) when (error is OperationCanceledException or WebSocketException or IOException)
    {
        room.Viewer.TrySetCanceled();
    }
});

await app.RunAsync();
return 0;

internal sealed record RelayPeer(WebSocket Socket, CancellationToken Disconnected);

internal sealed class RelayRoom
{
    private int claimed;
    internal TaskCompletionSource<RelayPeer> Viewer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Finished { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal bool Claim() => Interlocked.Exchange(ref claimed, 1) == 0;
    internal static bool IsHexKey(string? value) => value is { Length: 64 } && value.All(Uri.IsHexDigit);

    internal static async Task Forward(WebSocket source, WebSocket target, CancellationToken cancellation,
        byte[]? buffer = null, Task<ValueWebSocketReceiveResult>? first = null)
    {
        buffer ??= new byte[32 * 1024];
        while (true)
        {
            ValueWebSocketReceiveResult result = first is null
                ? await source.ReceiveAsync(buffer.AsMemory(), cancellation)
                : await first.WaitAsync(cancellation);
            first = null;
            if (result.MessageType != WebSocketMessageType.Binary) return;
            if (result.Count > 0)
                await target.SendAsync(buffer.AsMemory(0, result.Count), WebSocketMessageType.Binary, true, cancellation);
        }
    }
}
