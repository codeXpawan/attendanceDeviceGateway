using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Options;

namespace AttendanceDeviceGateway.Services;

public sealed class EmployeeImageSettings
{
    public string? ReachableEndpoint { get; set; }
    public long MaxUploadBytes { get; set; } = 5 * 1024 * 1024;

    public string GetPublicBaseUrl(HttpRequest request)
    {
        string host = string.IsNullOrWhiteSpace(ReachableEndpoint)
            ? request.Host.Host
            : ReachableEndpoint.Trim();

        if (Uri.CheckHostName(host) == UriHostNameType.Unknown)
        {
            throw new InvalidOperationException(
                "EmployeeImages:ReachableEndpoint must be a hostname or IP address without a scheme or port.");
        }

        var uriBuilder = new UriBuilder(request.Scheme, host);
        if (request.Host.Port is int port)
        {
            uriBuilder.Port = port;
        }

        return uriBuilder.Uri.GetLeftPart(UriPartial.Authority);
    }
}

public sealed record StoredEmployeeImage(string Url);

public interface IEmployeeImageStore
{
    Task<StoredEmployeeImage> SaveAsync(
        Stream content,
        string? contentType,
        string publicBaseUrl,
        CancellationToken cancellationToken);

    bool DeleteIfHosted(string? imageUrl, string publicBaseUrl);
}

public sealed class EmployeeImageTooLargeException : Exception;

public sealed class EmployeeImageStore : IEmployeeImageStore
{
    private const string ImagePathPrefix = "/employee-images/";
    private static readonly byte[] PngSignature =
        [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];

    private readonly string _directory;
    private readonly long _maxUploadBytes;

    public EmployeeImageStore(
        IWebHostEnvironment environment,
        IOptions<EmployeeImageSettings> settings)
    {
        _directory = Path.Combine(
            environment.ContentRootPath,
            "employee-images");

        _maxUploadBytes = settings.Value.MaxUploadBytes;

        if (_maxUploadBytes <= 0)
        {
            throw new InvalidOperationException(
                "EmployeeImages:MaxUploadBytes must be greater than zero.");
        }

    }

    public async Task<StoredEmployeeImage> SaveAsync(
        Stream content,
        string? contentType,
        string publicBaseUrl,
        CancellationToken cancellationToken)
    {
        string origin = GetOrigin(publicBaseUrl);

        string extension = contentType?.Split(';', 2)[0].Trim().ToLowerInvariant()
            switch
            {
                "image/jpeg" => ".jpg",
                "image/png" => ".png",
                _ => throw new InvalidDataException(
                    "Only JPEG and PNG images are supported.")
            };

        using var buffer = new MemoryStream();
        var chunk = new byte[81920];
        long totalBytes = 0;

        while (true)
        {
            int bytesRead = await content.ReadAsync(
                chunk.AsMemory(),
                cancellationToken);

            if (bytesRead == 0)
                break;

            totalBytes += bytesRead;
            if (totalBytes > _maxUploadBytes)
                throw new EmployeeImageTooLargeException();

            await buffer.WriteAsync(
                chunk.AsMemory(0, bytesRead),
                cancellationToken);
        }

        byte[] imageBytes = buffer.ToArray();

        if (!HasValidSignature(imageBytes, extension))
        {
            throw new InvalidDataException(
                "The uploaded file content does not match its image type.");
        }

        string fileName = $"{Guid.NewGuid():N}{extension}";
        Directory.CreateDirectory(_directory);

        await File.WriteAllBytesAsync(
            Path.Combine(_directory, fileName),
            imageBytes,
            cancellationToken);

        return new StoredEmployeeImage(
            $"{origin}{ImagePathPrefix}{fileName}");
    }

    public bool DeleteIfHosted(string? imageUrl, string publicBaseUrl)
    {
        string origin = GetOrigin(publicBaseUrl);

        if (!Uri.TryCreate(imageUrl, UriKind.Absolute, out var uri) ||
            !string.Equals(
                uri.GetLeftPart(UriPartial.Authority),
                origin,
                StringComparison.OrdinalIgnoreCase) ||
            !uri.AbsolutePath.StartsWith(
                ImagePathPrefix,
                StringComparison.Ordinal))
        {
            return false;
        }

        string fileName = uri.AbsolutePath[ImagePathPrefix.Length..];
        string extension = Path.GetExtension(fileName);

        if (Path.GetFileName(fileName) != fileName ||
            !Guid.TryParseExact(
                Path.GetFileNameWithoutExtension(fileName),
                "N",
                out var parsedGuid) ||
            (extension != ".jpg" && extension != ".png"))
        {
            return false;
        }

        string filePath = Path.Combine(_directory, fileName);
        if (!File.Exists(filePath))
            return false;

        File.Delete(filePath);
        return true;
    }

    private static string GetOrigin(string publicBaseUrl)
    {
        if (!Uri.TryCreate(
                publicBaseUrl,
                UriKind.Absolute,
                out var uri) ||
            (uri.Scheme != Uri.UriSchemeHttp &&
             uri.Scheme != Uri.UriSchemeHttps))
        {
            throw new InvalidOperationException(
                "The request must use an HTTP or HTTPS origin.");
        }

        return uri.GetLeftPart(UriPartial.Authority);
    }

    private static bool HasValidSignature(byte[] bytes, string extension)
    {
        if (extension == ".jpg")
        {
            return bytes.Length >= 3 &&
                   bytes[0] == 0xFF &&
                   bytes[1] == 0xD8 &&
                   bytes[2] == 0xFF;
        }

        return bytes.AsSpan().StartsWith(PngSignature);
    }
}
