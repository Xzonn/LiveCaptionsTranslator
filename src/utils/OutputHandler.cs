using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace LiveCaptionsTranslator.utils;

public class OutputHandler
{
    private volatile bool _exitRequested;
    private readonly ServerConfig _config = new();
    private readonly ConcurrentBag<WebSocket> _clients = [];
    private string? _lastText = null;
    private string _html = @"<!DOCTYPE html>
<html lang=""zh-cn"">

  <head>
    <meta name=""viewport"" content=""width=device-width, minimum-scale=1.0, maximum-scale=1.0, user-scalable=no""/>
    <title>实时字幕</title>
    <script>
      let reconnectAttempts = 0;
      const maxReconnectAttempts = 10;
      let reconnectTimer = null;

      function connectWebSocket() {
        const ws = new WebSocket(""ws://"" + window.location.host + ""/ws"");
        const originalDiv = document.getElementById(""original"");
        const translatedDiv = document.getElementById(""translated"");

        ws.onopen = () => {
          console.log(""已连接到服务器"");
          reconnectAttempts = 0; // 重置重连计数器
        };

        ws.onmessage = (event) => {
          const { original = """", translated = """" } = JSON.parse(event.data || ""{}"");
          originalDiv.innerText = original;
          translatedDiv.innerText = translated;
        };

        ws.onclose = (event) => {
          console.log(""连接断开，代码: "" + event.code);

          // 如果不是正常关闭，尝试重连
          if (event.code !== 1000) {
            if (reconnectAttempts < maxReconnectAttempts) {
              reconnectAttempts++;
              console.log(`尝试重连 (${reconnectAttempts}/${maxReconnectAttempts})...`);

              // 10s后重连，每次重连间隔递增
              reconnectTimer = setTimeout(connectWebSocket, 10000 * reconnectAttempts);
            } else {
              console.log(""已达到最大重连次数，停止尝试"");
            }
          }
        };

        ws.onerror = (error) => {
          console.error(""WebSocket错误:"", error);
        };
      }

      // 初始连接
      window.addEventListener(""load"", () => {
        connectWebSocket();
      });

      // 页面关闭时清理
      window.addEventListener(""beforeunload"", () => {
        if (reconnectTimer) clearTimeout(reconnectTimer);
      });
    </script>
  </head>

  <body>
    <div id=""original""></div>
    <div id=""translated""></div>
  </body>

</html>";

    public OutputHandler()
    {
        Console.CancelKeyPress += OnExit;
        AppDomain.CurrentDomain.ProcessExit += OnProcessExit;

        if (File.Exists("index.html"))
        {
            try
            {
                _html = File.ReadAllText("index.html");
                LogInfo("已加载自定义 HTML 文件: index.html");
            }
            catch (Exception ex)
            {
                LogError($"加载 HTML 文件时发生错误: {ex.Message}");
            }
        }
        else
        {
            LogWarning("未找到自定义 HTML 文件，使用默认HTML。");
        }
        File.WriteAllText("index.html", _html);

        if (File.Exists("config.json"))
        {
            try
            {
                var configJson = File.ReadAllText("config.json");
                _config = JsonSerializer.Deserialize<ServerConfig>(configJson) ?? _config;
                LogInfo("已加载配置文件: config.json");
            }
            catch (Exception ex)
            {
                LogError($"加载配置文件时发生错误: {ex.Message}");
            }
        }
        else
        {
            LogWarning("未找到配置文件，使用默认配置。");
        }
        File.WriteAllText("config.json", JsonSerializer.Serialize(_config, new JsonSerializerOptions { WriteIndented = true }));
    }

    private void OnExit(object? sender, ConsoleCancelEventArgs e)
    {
        e.Cancel = true;
        _exitRequested = true;

        ExitCleanup();
    }

    private void OnProcessExit(object? sender, EventArgs e)
    {
        _exitRequested = true;

        ExitCleanup();
    }

    private void ExitCleanup()
    {
        _exitRequested = true;

        try
        {
            // 清理所有WebSocket连接
            foreach (var client in _clients)
            {
                try
                {
                    if (client.State == WebSocketState.Open)
                    {
                        client.CloseAsync(WebSocketCloseStatus.NormalClosure, "Server shutting down", CancellationToken.None);
                    }
                    client.Dispose();
                }
                catch { }
            }
        }
        catch { }

        Environment.Exit(0);
    }

    public async Task StartServer()
    {
        // 启动HTTP监听 - 只监听本地回环地址
        var listener = new HttpListener();
        listener.Prefixes.Add($"http://{_config.Host}:{_config.Port}/");
        listener.Start();
        LogInfo($"服务器已启动，监听 {_config.Host}:{_config.Port}...");

        // 处理请求
        while (!_exitRequested)
        {
            try
            {
                var context = await listener.GetContextAsync();
                if (context.Request.IsWebSocketRequest)
                {
                    _ = Task.Run(() => ProcessWebSocketRequest(context));
                }
                else
                {
                    ProcessHttpRequest(context);
                }
            }
            catch (Exception ex)
            {
                LogError($"服务器处理请求时发生错误: {ex.Message}");
            }
        }
    }

    public void EndServer()
    {
        _exitRequested = true;

        ExitCleanup();
    }

    private async void ProcessWebSocketRequest(HttpListenerContext context)
    {
        WebSocket? webSocket = null;
        try
        {
            // 检查连接数限制
            if (_clients.Count >= _config.MaxConnections)
            {
                context.Response.StatusCode = 429;
                context.Response.Close();
                LogWarning("连接数已达上限，拒绝新连接");
                return;
            }

            var wsContext = await context.AcceptWebSocketAsync(null);
            webSocket = wsContext.WebSocket;

            webSocket.SendAsync(
              new ArraySegment<byte>(Encoding.UTF8.GetBytes(_lastText ?? "")),
              WebSocketMessageType.Text,
              true,
              CancellationToken.None).Wait();

            _clients.Add(webSocket);
            LogInfo($"客户端已连接，当前连接数: {_clients.Count}");

            // 保持连接打开
            var receiveBuffer = new byte[1024];
            while (webSocket.State == WebSocketState.Open && !_exitRequested)
            {
                var result = await webSocket.ReceiveAsync(new ArraySegment<byte>(receiveBuffer), CancellationToken.None);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "", CancellationToken.None);
                    break;
                }
            }
        }
        catch (WebSocketException ex)
        {
            LogError($"WebSocket错误: {ex.Message}");
        }
        catch (Exception ex)
        {
            LogError($"处理WebSocket请求时发生错误: {ex.Message}");
        }
        finally
        {
            if (webSocket != null)
            {
                // 从集合中移除（ConcurrentBag没有Remove方法，这里创建新的集合）
                CleanupDisconnectedClients();
                webSocket.Dispose();
            }
            LogInfo($"客户端断开，剩余连接数: {_clients.Count}");
        }
    }

    private void CleanupDisconnectedClients()
    {
        // 由于ConcurrentBag不支持Remove，这里定期清理断开的连接
        // 在实际应用中，可以考虑使用ConcurrentDictionary<Guid, WebSocket>
        var activeClients = new List<WebSocket>();

        while (_clients.TryTake(out var client))
        {
            if (client.State == WebSocketState.Open)
            {
                activeClients.Add(client);
            }
            else
            {
                try
                {
                    client.Dispose();
                }
                catch { }
            }
        }

        foreach (var client in activeClients)
        {
            _clients.Add(client);
        }
    }

    private void ProcessHttpRequest(HttpListenerContext context)
    {
        try
        {
            context.Response.ContentType = "text/html; charset=utf-8";
            var buffer = Encoding.UTF8.GetBytes(_html);
            context.Response.ContentLength64 = buffer.Length;
            context.Response.OutputStream.Write(buffer, 0, buffer.Length);
            context.Response.Close();
        }
        catch (Exception ex)
        {
            LogError($"处理HTTP请求时发生错误: {ex.Message}");
        }
    }


    public async Task BroadcastToClients(string original, string translated)
    {
        if (string.IsNullOrEmpty(original) && string.IsNullOrEmpty(translated)) return;
        var textModel = new TextModel() { Original = original, Translated = translated };
        var text = JsonSerializer.Serialize(textModel);
        if (text == _lastText) { return; }
        _lastText = text;

        var buffer = new ArraySegment<byte>(Encoding.UTF8.GetBytes(text));
        var tasks = new List<Task>();

        foreach (var client in _clients)
        {
            if (client.State == WebSocketState.Open)
            {
                tasks.Add(client.SendAsync(
                  buffer,
                  WebSocketMessageType.Text,
                  true,
                  CancellationToken.None));
            }
        }

        try
        {
            await Task.WhenAll(tasks);
        }
        catch (Exception ex)
        {
            LogError($"广播消息时发生错误: {ex.Message}");
        }
    }

    private static void LogInfo(string message) =>
      Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] INFO: {message}");

    private static void LogWarning(string message) =>
      Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] WARN: {message}");

    private static void LogError(string message) =>
      Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] ERROR: {message}");
}

public class ServerConfig
{
    public int Port { get; set; } = 32802;
    public string Host { get; set; } = "*";
    public int MaxConnections { get; set; } = 10;
    public int UpdateInterval { get; set; } = 100;
}


public class TextModel
{
    [JsonPropertyName("original")]
    public string Original { get; set; } = "";

    [JsonPropertyName("translated")]
    public string Translated { get; set; } = "";
}