using AttendanceDeviceGateway.Api;
using AttendanceDeviceGateway.Mqtt;
using AttendanceDeviceGateway.Middleware;
using AttendanceDeviceGateway.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.Configure<MqttSettings>(
    builder.Configuration.GetSection("Mqtt"));
builder.Services.AddValidation();
builder.Services.AddOpenApi();
builder.Services.AddExceptionHandler<ApiExceptionHandler>();
builder.Services.AddProblemDetails();
builder.Services.AddHttpClient<IClientPunchCardService, ClientPunchCardService>();

builder.Services.AddSingleton<MqttWorker>();

builder.Services.AddHostedService(provider =>
    provider.GetRequiredService<MqttWorker>());

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.MapEmployeeEndpoints();

app.Run();