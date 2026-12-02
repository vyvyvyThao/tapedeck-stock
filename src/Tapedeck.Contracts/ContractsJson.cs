using System.Text.Json;
using System.Text.Json.Serialization;

namespace Tapedeck.Contracts;

/// <summary>
/// JSON wire format for every contract. camelCase names, enums as strings, prices as exact
/// decimal numbers. Source-generated, so serialization needs no reflection and stays fast.
/// </summary>
/// <remarks>JSON is the M1 format because it is readable in the Kafka UI. The abstract leaves
/// Protobuf/Avro with a schema registry open; that switch would only touch this file.</remarks>
[JsonSourceGenerationOptions(JsonSerializerDefaults.Web, UseStringEnumConverter = true)]
[JsonSerializable(typeof(TradeEvent))]
[JsonSerializable(typeof(CandleEvent))]
[JsonSerializable(typeof(BookEvent))]
[JsonSerializable(typeof(QuoteEvent))]
[JsonSerializable(typeof(DepthEvent))]
[JsonSerializable(typeof(AlertEvent))]
[JsonSerializable(typeof(IReadOnlyList<TradeEvent>))]
[JsonSerializable(typeof(IReadOnlyList<CandleEvent>))]
public sealed partial class ContractsJson : JsonSerializerContext;
