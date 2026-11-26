using System.Net.Http.Json;

namespace AttendanceDeviceGateway.Services;

public interface IClientPunchCardService
{
    Task AddPunchCardAsync(
        AddPunchCardRequest request,
        CancellationToken cancellationToken);
}

public sealed class ClientPunchCardService(HttpClient httpClient)
    : IClientPunchCardService
{
    private const string Endpoint =
        "http://client.replsolutions.com.np/api/Client/AddPunchCard";

    public async Task AddPunchCardAsync(
        AddPunchCardRequest request,
        CancellationToken cancellationToken)
    {
        using var response = await httpClient.PostAsJsonAsync(
            Endpoint,
            request,
            cancellationToken);

        response.EnsureSuccessStatusCode();
    }
}

public sealed record AddPunchCardRequest(
    string DeviceIdentifier,
    string CardIdentifier,
    DateTimeOffset PunchOn,
    double Latitude,
    double Longitude);
