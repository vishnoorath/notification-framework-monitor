using NotifHarness.Api.Config;
using Serilog;
using StackExchange.Redis;
using System.Text.Json;
using System.Text.Json.Serialization;

var builder = WebApplication.CreateBuilder(args);

// Serilog from config (PRD §13: structured logs with envId/messageId/stage)
builder.Host.UseSerilog((ctx, lc) => lc
    .ReadFrom.Configuration(ctx.Configuration)
    .Enrich.FromLogContext());

// Controllers + JSON: camelCase, enums as camelCase strings, omit null
builder.Services.AddControllers().AddJsonOptions(o =>
{
    o.JsonSerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.CamelCase;
    o.JsonSerializerOptions.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
    o.JsonSerializerOptions.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull;
});

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(c =>
{
    c.SwaggerDoc("v1", new() { Title = "NotifHarness.Api", Version = "v1" });
});

// CORS — origins from Cors:AllowedOrigins (PRD §5.3)
builder.Services.AddCors(o => o.AddDefaultPolicy(p => p
    .WithOrigins(builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>()
        ?? new[] { "http://localhost:5173" })
    .AllowAnyHeader()
    .AllowAnyMethod()
    .AllowCredentials()));

// Redis multiplexer — singleton, lazy-connect so the API still boots if Redis is down.
var redisConnString = builder.Configuration["Redis:ConnectionString"] ?? "localhost:6379";
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var options = ConfigurationOptions.Parse(redisConnString);
    options.AbortOnConnectFail = false;       // boot even if Redis is offline; reconnect when it comes up
    options.ConnectRetry = 3;
    return ConnectionMultiplexer.Connect(options);
});

// Services are wired incrementally in later build steps:
// - (nothing left — KafkaConsumerManager registered below in step 12)

builder.Services.AddSingleton<EnvRepository>();
builder.Services.AddSingleton<EnvStore>();
builder.Services.AddSingleton<NotifHarness.Api.Services.RedisCache>();
builder.Services.AddSingleton<NotifHarness.Api.Services.SqlMetadataCache>();
builder.Services.AddSingleton<NotifHarness.Api.Services.SseBroadcaster>();
builder.Services.AddSingleton<NotifHarness.Api.Services.MessageRing>();
builder.Services.AddSingleton<NotifHarness.Api.Services.KafkaTester>();
builder.Services.AddSingleton<NotifHarness.Api.Services.KafkaConsumerManager>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<NotifHarness.Api.Services.KafkaConsumerManager>());

// DSL — per-scope so each message gets its own Engine state via JintRunner.
builder.Services.AddScoped<NotifHarness.Api.Pipeline.Dsl.JintRunner>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.Dsl.ReferenceSubstitutor>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.Dsl.ExpressionResolver>();

// 12 pipeline stages — registration order = execution order (PRD §7.4).
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.ReceivedStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.ParseValueStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.KeyMatchStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.GuardEvalStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.InputMapStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.SqlExecStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.OutputMapStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.ReceiverMapStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.LangResolveStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.RouteSubstituteStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.DispatchStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.IStage, NotifHarness.Api.Pipeline.Stages.CompleteStage>();
builder.Services.AddScoped<NotifHarness.Api.Pipeline.PipelineEngine>();

var app = builder.Build();

app.UseSerilogRequestLogging();
app.UseCors();

// RFC 7807 problem+json for unhandled exceptions
app.UseExceptionHandler(o => o.Run(async ctx =>
{
    ctx.Response.ContentType = "application/problem+json";
    ctx.Response.StatusCode = StatusCodes.Status500InternalServerError;
    var feature = ctx.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>();
    var problem = new
    {
        type = "about:blank",
        title = "Internal Server Error",
        status = 500,
        detail = feature?.Error.Message,
        traceId = ctx.TraceIdentifier
    };
    await ctx.Response.WriteAsync(JsonSerializer.Serialize(problem));
}));

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapControllers();

// Health probe — also confirms the API booted
app.MapGet("/healthz", () => Results.Ok(new { ok = true, ts = DateTimeOffset.UtcNow }));

app.Run();
