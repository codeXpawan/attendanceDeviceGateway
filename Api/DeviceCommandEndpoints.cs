using System.ComponentModel.DataAnnotations;
using System.Text.Json;
using System.Text.Json.Nodes;
using AttendanceDeviceGateway.Mqtt;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace AttendanceDeviceGateway.Api;

public static class DeviceCommandEndpoints
{
    private static readonly IReadOnlyDictionary<string, string> MessageTypes =
        new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["employee_update"] = "employee_update",
            ["specificDataUpdate"] = "specificDataUpdate",
            ["setAccessSettings"] = "setAccessSettings",
            ["employee_delete"] = "employee_delete",
            ["empty"] = "empty",
            ["reboot"] = "reboot",
            ["synchronousOne"] = "synchronousOne",
            ["employee_get_one"] = "synchronousOne",
            ["synchronous"] = "synchronous",
            ["employee_get"] = "synchronous"
        };

    public static WebApplication MapDeviceCommandEndpoints(
        this WebApplication app)
    {
        app.MapPost(
                "/api/devices/{deviceId}/commands",
                async Task<Results<Ok<DeviceCommandResponse>, ProblemHttpResult>> (
                    string deviceId,
                    DeviceCommandRequest request,
                    MqttWorker mqttWorker,
                    IOptions<MqttSettings> settings,
                    CancellationToken cancellationToken) =>
                {
                    if (!settings.Value.Devices.Any(
                            device => device.DeviceId == deviceId))
                    {
                        return TypedResults.Problem(
                            title: "Device not configured",
                            statusCode: StatusCodes.Status404NotFound);
                    }

                    if (!MessageTypes.TryGetValue(
                            request.Type,
                            out string? messageType))
                    {
                        return TypedResults.Problem(
                            title: "Unsupported command type",
                            detail: "Select one of the supported device command types.",
                            statusCode: StatusCodes.Status400BadRequest);
                    }

                    if (!request.TryBuildCommandFields(
                            out JsonObject commandFields,
                            out string? validationError))
                    {
                        return TypedResults.Problem(
                            title: "Invalid command data",
                            detail: validationError,
                            statusCode: StatusCodes.Status400BadRequest);
                    }

                    try
                    {
                        string logId =
                            await mqttWorker.PublishDeviceCommandAsync(
                                deviceId,
                                messageType,
                                commandFields,
                                cancellationToken);

                        return TypedResults.Ok(
                            new DeviceCommandResponse(logId, messageType));
                    }
                    catch (InvalidOperationException)
                    {
                        return TypedResults.Problem(
                            title: "MQTT client is not connected",
                            statusCode: StatusCodes.Status503ServiceUnavailable);
                    }
                })
            .WithName("SendDeviceCommand")
            .WithSummary("Send a supported command to an attendance device")
            .WithDescription(
                "Publishes a supported device command. The message type is selected from the existing Python sender types.")
            .Produces<DeviceCommandResponse>(StatusCodes.Status200OK)
            .Produces<ProblemDetails>(StatusCodes.Status400BadRequest)
            .Produces<ProblemDetails>(StatusCodes.Status404NotFound)
            .Produces<ProblemDetails>(StatusCodes.Status503ServiceUnavailable);

        return app;
    }
}

/// <summary>Command type and data submitted for an attendance device.</summary>
public sealed record DeviceCommandRequest
{
    [Required]
    public required string Type { get; init; }

    public JsonElement Data { get; init; }

    public int? Empty { get; init; }

    public JsonElement Data2 { get; init; }

    public bool TryBuildCommandFields(
        out JsonObject commandFields,
        out string? error)
    {
        commandFields = new JsonObject();
        error = null;

        switch (Type)
        {
            case "employee_update":
                if (Data.ValueKind != JsonValueKind.Array ||
                    Data.EnumerateArray().Any(
                        employee => employee.ValueKind != JsonValueKind.Object))
                {
                    error = "employee_update data must be an array of employee objects.";
                    return false;
                }

                if (Data.GetArrayLength() == 0)
                {
                    error = "Add at least one employee to employee_update data.";
                    return false;
                }

                commandFields["data"] = JsonNode.Parse(Data.GetRawText());
                return true;

            case "employee_delete":
                return TryBuildDeleteFields(commandFields, out error);

            case "empty":
            case "reboot":
                commandFields["data"] = new JsonObject();
                return true;

            case "specificDataUpdate":
            case "setAccessSettings":
            case "synchronousOne":
            case "employee_get_one":
            case "synchronous":
            case "employee_get":
                if (Data.ValueKind != JsonValueKind.Object)
                {
                    error = $"{Type} data must be a JSON object.";
                    return false;
                }

                commandFields["data"] = JsonNode.Parse(Data.GetRawText());
                return true;

            default:
                error = "The selected command type is not supported.";
                return false;
        }
    }

    private bool TryBuildDeleteFields(
        JsonObject commandFields,
        out string? error)
    {
        error = null;

        if (Empty is not (0 or 1))
        {
            error = "Choose whether to delete all employees or selected employees.";
            return false;
        }

        commandFields["empty"] = Empty.Value;
        if (Empty == 1)
            return true;

        if (Data2.ValueKind != JsonValueKind.Array ||
            Data2.GetArrayLength() == 0)
        {
            error = "Select at least one employee to delete.";
            return false;
        }

        var employeeIds = new JsonArray();
        foreach (JsonElement employee in Data2.EnumerateArray())
        {
            if (employee.ValueKind != JsonValueKind.Object ||
                !employee.TryGetProperty(
                    "employeeId",
                    out JsonElement employeeId) ||
                employeeId.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
            {
                error = "Each selected employee must include an employeeId.";
                return false;
            }

            employeeIds.Add(JsonNode.Parse(employeeId.GetRawText()));
        }

        commandFields["data"] = employeeIds;
        commandFields["data2"] = JsonNode.Parse(Data2.GetRawText());
        return true;
    }
}

/// <summary>Confirmation that a device command was published.</summary>
public sealed record DeviceCommandResponse(string LogId, string Type);
