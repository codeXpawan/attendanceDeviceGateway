namespace AttendanceDeviceGateway.Mqtt;

public class MqttSettings
{
    public string Host { get; set; } = "";
    public int Port { get; set; }
    public string Username { get; set; } = "";
    public string Password { get; set; } = "";
    public string ClientId { get; set; } = "";
    public bool UseTls { get; set; }
    public int ReconnectDelaySeconds { get; set; } = 5;
    public int EmployeeCommandAckTimeoutSeconds { get; set; } = 10;

    public List<DeviceSettings> Devices { get; set; } = [];
}

public class DeviceSettings
{
    public string DeviceId { get; set; } = "";
    public string DeviceIdentifier { get; set; } = "";
    public string Token { get; set; } = "";

    public string InfoTopic { get; set; } = "";
    public string ResultServerTopic { get; set; } = "";
    public string OrderTopic { get; set; } = "";
    public string ResultDeviceTopic { get; set; } = "";
}