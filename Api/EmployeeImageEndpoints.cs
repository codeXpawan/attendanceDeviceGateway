using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;
using AttendanceDeviceGateway.Services;

namespace AttendanceDeviceGateway.Api;

public static class EmployeeImageEndpoints
{
    public static WebApplication MapEmployeeImageEndpoints(
        this WebApplication app)
    {
        app.MapPost(
                "/api/employee-images",
                async Task<Results<Ok<EmployeeImageUploadResponse>, ProblemHttpResult>> (
                    HttpRequest request,
                    IEmployeeImageStore imageStore,
                    IOptions<EmployeeImageSettings> settings,
                    CancellationToken cancellationToken) =>
                {
                    try
                    {
                        string publicBaseUrl =
                            settings.Value.GetPublicBaseUrl(request);

                        var image = await imageStore.SaveAsync(
                            request.Body,
                            request.ContentType,
                            publicBaseUrl,
                            cancellationToken);

                        return TypedResults.Ok(
                            new EmployeeImageUploadResponse(image.Url));
                    }
                    catch (EmployeeImageTooLargeException)
                    {
                        return TypedResults.Problem(
                            title: "Image is too large",
                            detail: "The image must be smaller than 150 KB.",
                            statusCode: StatusCodes.Status413PayloadTooLarge);
                    }
                    catch (InvalidDataException)
                    {
                        return TypedResults.Problem(
                            title: "Unsupported image",
                            detail: "Upload a valid JPEG or PNG image.",
                            statusCode: StatusCodes.Status415UnsupportedMediaType);
                    }
                })
            .WithName("UploadEmployeeImage")
            .WithSummary("Upload a JPEG or PNG employee photo")
            .WithDescription(
                "Stores an image and returns a URL reachable by the attendance device.")
            .Produces<EmployeeImageUploadResponse>(StatusCodes.Status200OK)
            .Produces<ProblemDetails>(StatusCodes.Status413PayloadTooLarge)
            .Produces<ProblemDetails>(StatusCodes.Status415UnsupportedMediaType);

        return app;
    }
}

/// <summary>URL for an uploaded employee image.</summary>
public sealed record EmployeeImageUploadResponse(string Url);
