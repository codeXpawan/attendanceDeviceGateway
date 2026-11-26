using System.Globalization;
using System.Text;
using System.Text.Json;
using AttendanceDeviceGateway.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using MQTTnet;
using MQTTnet.Protocol;

namespace AttendanceDeviceGateway.Mqtt;

public class MqttWorker : BackgroundService
{
    private readonly ILogger<MqttWorker> _logger;
    private readonly MqttSettings _settings;
    private readonly IServiceScopeFactory _scopeFactory;

    private IMqttClient? _client;

    private readonly MqttClientFactory _factory = new();

    public MqttWorker(
        ILogger<MqttWorker> logger,
        IOptions<MqttSettings> settings,
        IServiceScopeFactory scopeFactory)
    {
        _logger = logger;
        _settings = settings.Value;
        _scopeFactory = scopeFactory;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        _client = _factory.CreateMqttClient();

        _client.ApplicationMessageReceivedAsync +=
            HandleMessageAsync;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!_client.IsConnected)
                {
                    await ConnectAsync(stoppingToken);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex,
                    "MQTT connection failed.");
            }

            await Task.Delay(
                TimeSpan.FromSeconds(
                    _settings.ReconnectDelaySeconds),
                stoppingToken);
        }
    }

    private async Task ConnectAsync(
        CancellationToken cancellationToken)
    {
        var optionsBuilder = new MqttClientOptionsBuilder()
            .WithTcpServer(_settings.Host, _settings.Port)
            .WithClientId(_settings.ClientId)
            .WithCleanSession();

        if (!string.IsNullOrWhiteSpace(_settings.Username))
        {
            optionsBuilder.WithCredentials(
                _settings.Username,
                _settings.Password);
        }

        if (_settings.UseTls)
        {
            optionsBuilder.WithTlsOptions(tls => tls.UseTls());
        }

        var options = optionsBuilder.Build();

        await _client!.ConnectAsync(options, cancellationToken);

        _logger.LogInformation(
            "Connected to MQTT broker {Host}:{Port}",
            _settings.Host,
            _settings.Port);

        foreach (var device in _settings.Devices)
        {
            string infoTopic =
                $"{device.InfoTopic}{device.Token}/{device.DeviceId}";

            string resultTopic =
                $"{device.ResultServerTopic}{device.Token}/{device.DeviceId}";

            await _client.SubscribeAsync(
                new MqttTopicFilterBuilder()
                    .WithTopic(infoTopic)
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            await _client.SubscribeAsync(
                new MqttTopicFilterBuilder()
                    .WithTopic(resultTopic)
                    .WithQualityOfServiceLevel(
                        MqttQualityOfServiceLevel.AtLeastOnce)
                    .Build(),
                cancellationToken);

            _logger.LogInformation(
                "Subscribed to {InfoTopic} and {ResultTopic}",
                infoTopic,
                resultTopic);
        }
    }

    private async Task HandleMessageAsync(
        MqttApplicationMessageReceivedEventArgs args)
    {
        try
        {
            string topic = args.ApplicationMessage.Topic;

            string payload = args.ApplicationMessage.ConvertPayloadToString();

            using var document = JsonDocument.Parse(payload);

            var root = document.RootElement;

            if (!root.TryGetProperty("type", out var typeElement))
                return;

            string? type = typeElement.GetString();

            _logger.LogInformation(
                "MQTT message received on {Topic} with type {MessageType}",
                topic,
                type);

            if (type == "note")
            {
                await SendAttendanceAckAsync(
                    topic,
                    root);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Error processing MQTT message.");
        }
    }

    private async Task SendAttendanceAckAsync(
        string receivedTopic,
        JsonElement root)
    {
        string? deviceId = null;
        string? logId = null;
        string? noteTime = null;
        string? employeeNumberId = null;

        if (root.TryGetProperty("device_id", out var deviceIdElement))
            deviceId = deviceIdElement.GetString();

        if (root.TryGetProperty("log_id", out var logIdElement))
            logId = logIdElement.GetString();

        if (root.TryGetProperty("data", out var data))
        {
            if (data.TryGetProperty("deviceId", out var dataDeviceId))
                deviceId ??= dataDeviceId.GetString();

            if (data.TryGetProperty("noteTime", out var timeElement))
                noteTime = timeElement.GetString();

            if (data.TryGetProperty("employeeNumberId", out var numberIdElement))
                employeeNumberId = ReadStringValue(numberIdElement);
        }

        employeeNumberId = employeeNumberId?.Trim();

        // Find the registered device using the received topic.
        var device = _settings.Devices.FirstOrDefault(d =>
        {
            string expected =
                $"{d.InfoTopic}{d.Token}/{d.DeviceId}";

            return receivedTopic == expected;
        });

        if (device == null)
        {
            _logger.LogWarning(
                "Cannot identify device for attendance note on topic {Topic}.",
                receivedTopic);
            return;
        }

        if (!string.IsNullOrEmpty(employeeNumberId) &&
            employeeNumberId != "-1")
        {
            if (!DateTimeOffset.TryParse(
                    noteTime,
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.AssumeUniversal,
                    out var punchOn))
            {
                throw new JsonException(
                    "Attendance note is missing a valid noteTime.");
            }

            using var scope = _scopeFactory.CreateScope();
            var punchCardService = scope.ServiceProvider
                .GetRequiredService<IClientPunchCardService>();

            await punchCardService.AddPunchCardAsync(
                new AddPunchCardRequest(
                    device.DeviceIdentifier,
                    $"{device.DeviceId}_{employeeNumberId}",
                    punchOn,
                    27.66,
                    85.36),
                CancellationToken.None);

            _logger.LogInformation(
                "Attendance note forwarded for device {DeviceId} and employee number {EmployeeNumberId}.",
                device.DeviceId,
                employeeNumberId);
        }
        else
        {
            _logger.LogWarning(
                "Attendance note on topic {Topic} has no registered employeeNumberId; skipping punch-card forwarding.",
                receivedTopic);
        }

        string ackTopic =
            $"{device.ResultDeviceTopic}{device.Token}/{device.DeviceId}";

        var acknowledgement = new
        {
            type = "note",
            log_id = logId ?? Guid.NewGuid().ToString("N"),
            code = 200,
            msg = "ok",
            data = new
            {
                noteTime
            }
        };

        string json = JsonSerializer.Serialize(acknowledgement);

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(ackTopic)
            .WithPayload(json)
            .WithQualityOfServiceLevel(
                MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        await _client!.PublishAsync(message);

        _logger.LogInformation(
            "Attendance ACK sent to {Topic}: {Payload}",
            ackTopic,
            json);
    }

    private static string? ReadStringValue(JsonElement element) =>
        element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => element.GetRawText(),
            _ => null
        };

    public async Task<string> PublishCommandAsync(
        string deviceId,
        string type,
        object data,
        CancellationToken cancellationToken = default)
    {
        var device = _settings.Devices.FirstOrDefault(
            d => d.DeviceId == deviceId);

        if (device == null)
            throw new InvalidOperationException(
                $"Device {deviceId} not configured.");

        if (_client == null || !_client.IsConnected)
            throw new InvalidOperationException(
                "MQTT client is not connected.");

        string topic =
            $"{device.OrderTopic}{device.Token}/{device.DeviceId}";

        string logId = Guid.NewGuid().ToString("N")[..16];

        var command = new
        {
            type,
            log_id = logId,
            data
        };

        string payload = JsonSerializer.Serialize(command);

        var message = new MqttApplicationMessageBuilder()
            .WithTopic(topic)
            .WithPayload(payload)
            .WithQualityOfServiceLevel(
                MqttQualityOfServiceLevel.AtLeastOnce)
            .Build();

        await _client.PublishAsync(message, cancellationToken);

        _logger.LogInformation(
            "Command {CommandType} published to {Topic}",
            type,
            topic);

        return logId;
    }

    public override async Task StopAsync(
        CancellationToken cancellationToken)
    {
        if (_client?.IsConnected == true)
        {
            await _client.DisconnectAsync(
                cancellationToken: cancellationToken);
        }

        await base.StopAsync(cancellationToken);
    }
}