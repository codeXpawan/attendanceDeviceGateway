using AttendanceDeviceGateway.Api;
using AttendanceDeviceGateway.Mqtt;
using AttendanceDeviceGateway.Middleware;
using AttendanceDeviceGateway.Services;
using Microsoft.Extensions.FileProviders;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<MqttSettings>(
    builder.Configuration.GetSection("Mqtt"));
builder.Services.Configure<EmployeeImageSettings>(
    builder.Configuration.GetSection("EmployeeImages"));
builder.Services.AddValidation();
builder.Services.AddOpenApi();
builder.Services.AddExceptionHandler<ApiExceptionHandler>();
builder.Services.AddProblemDetails();
builder.Services.AddHttpClient<IClientPunchCardService, ClientPunchCardService>();
builder.Services.AddSingleton<IEmployeeImageStore, EmployeeImageStore>();

builder.Services.AddSingleton<MqttWorker>();

builder.Services.AddHostedService(provider =>
    provider.GetRequiredService<MqttWorker>());

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseDefaultFiles();
app.UseStaticFiles();

var imageDirectory = Path.Combine(
    app.Environment.ContentRootPath,
    "employee-images");
Directory.CreateDirectory(imageDirectory);
app.UseStaticFiles(new StaticFileOptions
{
    FileProvider = new PhysicalFileProvider(imageDirectory),
    RequestPath = "/employee-images"
});

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapEmployeeEndpoints();
app.MapDeviceCommandEndpoints();
app.MapEmployeeImageEndpoints();

app.Run();