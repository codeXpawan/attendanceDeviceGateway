using System.ComponentModel.DataAnnotations;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using AttendanceDeviceGateway.Mqtt;
using AttendanceDeviceGateway.Services;

namespace AttendanceDeviceGateway.Api;

public static class EmployeeEndpoints
{
    public static WebApplication MapEmployeeEndpoints(this WebApplication app)
    {
        app.MapGet(
                "/api/devices",
                (IOptions<MqttSettings> settings) =>
                    TypedResults.Ok(
                        settings.Value.Devices
                            .Select(device => device.DeviceId)
                            .ToArray()))
            .WithName("GetConfiguredDevices")
            .WithSummary("List configured attendance devices")
            .Produces<string[]>(StatusCodes.Status200OK);

        app.MapPost(
                "/api/devices/{deviceId}/employees",
                async Task<Results<Accepted<EmployeeAddResponse>, ProblemHttpResult>> (
                    string deviceId,
                    AddEmployeeRequest employee,
                    MqttWorker mqttWorker,
                    IClientPunchCardService punchCardService,
                    IEmployeeImageStore imageStore,
                    IOptions<MqttSettings> settings,
                    IOptions<EmployeeImageSettings> imageSettings,
                    HttpContext httpContext,
                    ILoggerFactory loggerFactory,
                    CancellationToken cancellationToken) =>
                {
                    var logger = loggerFactory.CreateLogger(
                        "AttendanceDeviceGateway.Api.EmployeeEndpoints");

                    var device = settings.Value.Devices.FirstOrDefault(
                        d => d.DeviceId == deviceId);

                    if (device is null)
                    {
                        return TypedResults.Problem(
                            title: "Device not configured",
                            statusCode: StatusCodes.Status404NotFound);
                    }

                    try
                    {
                        string logId = await mqttWorker.PublishCommandAsync(
                            deviceId,
                            "employee_add",
                            new[] { employee },
                            cancellationToken);

                        try
                        {
                            await punchCardService.AddPunchCardAsync(
                                new AddPunchCardRequest(
                                    device.DeviceIdentifier,
                                    $"{device.DeviceId}_{employee.EmployeeNumberId}",
                                    DateTimeOffset.UtcNow,
                                    27.66,
                                    85.36),
                                cancellationToken);
                        }
                        catch (HttpRequestException ex)
                        {
                            logger.LogWarning(
                                ex,
                                "Punch-card registration failed for device {DeviceId} after MQTT employee command {LogId} was published.",
                                deviceId,
                                logId);

                            return TypedResults.Problem(
                                title: "Punch-card registration failed",
                                detail: "The employee command was published, but the client punch-card request failed.",
                                statusCode: StatusCodes.Status502BadGateway);
                        }
                        catch (OperationCanceledException ex)
                            when (!cancellationToken.IsCancellationRequested)
                        {
                            logger.LogWarning(
                                ex,
                                "Punch-card registration timed out for device {DeviceId} after MQTT employee command {LogId} was published.",
                                deviceId,
                                logId);

                            return TypedResults.Problem(
                                title: "Punch-card registration timed out",
                                detail: "The employee command was published, but the client punch-card request timed out.",
                                statusCode: StatusCodes.Status502BadGateway);
                        }

                        try
                        {
                            imageStore.DeleteIfHosted(
                                employee.EmployeePhoto,
                                imageSettings.Value.GetPublicBaseUrl(
                                    httpContext.Request));
                        }
                        catch (IOException ex)
                        {
                            logger.LogError(
                                ex,
                                "Employee registration succeeded but image cleanup failed for device {DeviceId} and employee number {EmployeeNumberId}.",
                                deviceId,
                                employee.EmployeeNumberId);

                            return TypedResults.Problem(
                                title: "Registration succeeded but image cleanup failed",
                                detail: "The employee was registered, but the uploaded image could not be removed.",
                                statusCode: StatusCodes.Status500InternalServerError);
                        }
                        catch (UnauthorizedAccessException ex)
                        {
                            logger.LogError(
                                ex,
                                "Employee registration succeeded but image cleanup failed for device {DeviceId} and employee number {EmployeeNumberId}.",
                                deviceId,
                                employee.EmployeeNumberId);

                            return TypedResults.Problem(
                                title: "Registration succeeded but image cleanup failed",
                                detail: "The employee was registered, but the uploaded image could not be removed.",
                                statusCode: StatusCodes.Status500InternalServerError);
                        }

                        return TypedResults.Accepted(
                            uri: (string?)null,
                            value: new EmployeeAddResponse(logId));
                    }
                    catch (InvalidOperationException)
                    {
                        return TypedResults.Problem(
                            title: "MQTT client is not connected",
                            statusCode: StatusCodes.Status503ServiceUnavailable);
                    }
                })
            .WithName("AddEmployee")
            .WithSummary("Send an employee_add command to a device")
            .WithDescription(
                "Publishes an employee_add command and registers the corresponding punch card with the client service.")
            .Produces<EmployeeAddResponse>(StatusCodes.Status202Accepted)
            .Produces<ProblemDetails>(StatusCodes.Status404NotFound)
            .Produces<ProblemDetails>(StatusCodes.Status503ServiceUnavailable)
            .Produces<ProblemDetails>(StatusCodes.Status502BadGateway)
            .Produces<ProblemDetails>(StatusCodes.Status500InternalServerError);

        return app;
    }
}

/// <summary>Employee fields sent to the attendance device.</summary>
public sealed record AddEmployeeRequest
{
    [Required]
    public required string EmployeeId { get; init; }

    [Required]
    public required string EmployeeNumberId { get; init; }

    [Required]
    public required string EmployeeName { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeeIc { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeePassword { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? EmployeeType { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeeGroupId { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeeGroupName { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeePhone { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public double? EmployeeShold { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeeIdentity { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? EmployeeAddress { get; init; }

    public required DevicePassRequest DevicePassBean { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? EmployeePeriod { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? EmployeeShift { get; init; }

    [Required]
    public required string FaceType { get; init; }

    [Required]
    public required string EmployeePhotoWay { get; init; }

    [Required]
    public required string EmployeePhoto { get; init; }
}

/// <summary>Device access-pass settings included with an employee command.</summary>
public sealed record DevicePassRequest
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? DevicePassStart { get; init; }

    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? DevicePassEnd { get; init; }

    public required int DevicePassNumber { get; init; }

    public required int DevicePassTimeOver { get; init; }
}

/// <summary>Confirmation that the employee command was published.</summary>
public sealed record EmployeeAddResponse(string LogId);
