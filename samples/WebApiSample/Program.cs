using KafkaHighThroughput.Hosting;
using KafkaHighThroughput.Hosting.Extensions;
using WebApiSample.Consumers;
using WebApiSample.Producers;

var builder = WebApplication.CreateBuilder(args);

//builder.WebHost.UseUrls("http://127.0.0.1:8088");

builder.Configuration.AddJsonFile("appsettings.Sample.json", optional: true, reloadOnChange: true);

builder.Services
    .AddKafkaHighThroughput(builder.Configuration)
    .AddProducerClients()
    .AddProducerClient<OrdersProducerClient, string, OrderMessage>()
    .AddConsumerWorkers()
    .AddTopicConsumer<OrdersConsumer, string, OrderMessage>()
    .AddJsonSerialization<OrderMessage>()
    .AddHealthChecks();

// --- Consumer-worker infrastructure --------------------------------------------
// Binds the "KafkaConsumerWorkers" section of appsettings.json (see
// appsettings.Sample.json alongside this file) and registers the appsettings
// config provider as the default source.

// --- OPTIONAL: switch to database-backed config, or a DB-first/appsettings
// -fallback hybrid. Requires an IKafkaConsumerConfigRepository implementation
// registered against your actual data access layer - see
// EfCoreKafkaConsumerConfigRepository.cs.txt for a sketch against EF Core.
//
// builder.Services.AddScoped<IKafkaConsumerConfigRepository, EfCoreKafkaConsumerConfigRepository>();
// builder.Services.UseCompositeConfigProvider(); // or UseDatabaseConfigProvider()

// --- Register one worker per topic consumer class --------------------------------
// Program.cs only registers - it holds no business logic and no message-handling
// closures. Each consumer class owns its own topic's deserialization, validation,
// and processing logic, and declares its own config name via ConsumerName. Each
// call below adds a distinct BackgroundService; the host starts, supervises, and
// stops all of them automatically alongside the HTTP pipeline.
//
// OrdersConsumer and PaymentsConsumer read from the primary cluster;
// ClickstreamConsumer reads from a completely separate analytics cluster - no
// special handling needed, each worker resolves its own BootstrapServers from its
// own config entry (see appsettings.Sample.json).
//builder.Services.AddKafkaTopicConsumer<PaymentsConsumer, string, string>();
//builder.Services.AddKafkaTopicConsumer<ClickstreamConsumer, string, string>();

// Dependencies used by the consumer classes above.
builder.Services.AddScoped<IOrderRepository, OrderRepository>();
builder.Services.AddScoped<IPaymentProcessor, PaymentProcessor>();

// --- Producer-client infrastructure ----------------------------------------------
// Binds the "KafkaProducerClients" section of appsettings.json and registers the
// appsettings config provider as the default source - the producer-side mirror of
// AddKafkaConsumerWorkers above.

// --- OPTIONAL: switch to database-backed config, or a DB-first/appsettings
// -fallback hybrid, the same way as consumers:
//
// builder.Services.AddScoped<IKafkaProducerConfigRepository, EfCoreKafkaProducerConfigRepository>();
// builder.Services.UseCompositeProducerConfigProvider(); // or UseDatabaseProducerConfigProvider()

// --- Register one client per producer purpose/cluster -----------------------------
// Same shape as consumers: a real class per producer, not a producer resolved by
// string name at the call site. OrdersProducerClient and AnalyticsProducerClient
// use separate typed contracts, and each is registered under its own name
// (ProducerName) and gets its own independent connection, channel, and metrics -
// see appsettings.Sample.json's "KafkaProducerClients" section for their settings.
// Each client's underlying producer begins initializing during host startup and is
// then just a normal injectable singleton; publish calls transparently await that
// initialization if it hasn't finished yet (see KafkaProducerClientBase.GetProducerAsync).

builder.Services.AddControllers();

// Register Swagger generators
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();


var app = builder.Build();

// --- CONFIGURE THE HTTP REQUEST PIPELINE ---
// Keep the machine-readable document available in every environment so this sample
// can be used as a deployment/startup smoke target. Production applications can
// apply their own authorization or environment policy around API documentation.
app.UseSwagger();

if (app.Environment.IsDevelopment())
{
    // Enable middleware to serve the Swagger UI webpage
    app.UseSwaggerUI(c =>
    {
        c.SwaggerEndpoint("/swagger/v1/swagger.json", "My API V1");
        c.RoutePrefix = "swagger";
    });
}

app.MapGet("/", () => Results.Ok(new
{
    service = "KafkaHighThroughput WebApiSample",
    status = "ready",
}));
app.MapControllers();

// Background workers (AddKafkaTopicConsumer) and producer-client initializers
// (AddKafkaProducerClient) are both registered via AddHostedService internally -
// they start automatically as part of host startup, no additional wiring needed here.
await app.RunAsync();
