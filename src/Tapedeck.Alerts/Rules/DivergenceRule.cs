using System.Globalization;
using Tapedeck.Contracts;

namespace Tapedeck.Alerts.Rules;

/// <summary>
/// Flags when the same symbol trades at noticeably different prices on two exchanges: the mid
/// prices (halfway between best bid and best ask) differ by at least a threshold, for at least a
/// few seconds. Normally arbitrage traders close such gaps almost immediately, so a lasting one
/// is unusual: one venue is under stress, or one of our feeds is wrong.
/// </summary>
/// <remarks>Quotes are keyed by symbol in Kafka, so both exchanges' quotes for a symbol arrive in
/// the same partition, in order, at the same consumer instance.</remarks>
public sealed class DivergenceRule(DivergenceOptions options)
{
    readonly Dictionary<string, Dictionary<string, QuoteEvent>> _latest = new(StringComparer.Ordinal); // symbol → exchange → quote
    readonly Dictionary<string, PairState> _pairs = new(StringComparer.Ordinal);

    public List<AlertEvent> Check(QuoteEvent quote)
    {
        var alerts = new List<AlertEvent>();
        if (!_latest.TryGetValue(quote.Symbol, out var byExchange))
            _latest[quote.Symbol] = byExchange = new Dictionary<string, QuoteEvent>(StringComparer.Ordinal);
        byExchange[quote.Exchange] = quote;

        foreach (var other in byExchange.Values)
        {
            if (other.Exchange == quote.Exchange) continue;
            if (Math.Abs((quote.EventTime - other.EventTime).TotalSeconds) > options.MaxQuoteAgeSeconds) continue;

            // Order the pair by name so "coinbase vs kraken" and "kraken vs coinbase" share one state.
            var (a, b) = string.CompareOrdinal(quote.Exchange, other.Exchange) < 0 ? (quote, other) : (other, quote);
            var key = $"{quote.Symbol}:{a.Exchange}:{b.Exchange}";
            if (!_pairs.TryGetValue(key, out var state)) _pairs[key] = state = new PairState();

            var avgMid = (a.Mid + b.Mid) / 2;
            if (avgMid == 0) continue;
            var bps = (a.Mid - b.Mid) / avgMid * 10_000m;
            var now = quote.EventTime;

            if (Math.Abs(bps) < options.ThresholdBps)
            {
                state.DivergingSince = null;
                continue;
            }

            state.DivergingSince ??= now;
            var lasted = (now - state.DivergingSince.Value).TotalSeconds;
            var cooledDown = state.LastAlert is not { } lastAlert || (now - lastAlert).TotalSeconds >= options.CooldownSeconds;
            if (lasted < options.SustainSeconds || !cooledDown) continue;

            state.LastAlert = now;
            var (high, low) = a.Mid > b.Mid ? (a, b) : (b, a);
            alerts.Add(new AlertEvent
            {
                AlertId = $"price_divergence:{key}:{now.UtcTicks}",
                Rule = "price_divergence",
                Severity = Math.Abs(bps) >= options.ThresholdBps * 3 ? AlertSeverity.Critical : AlertSeverity.Warning,
                Exchange = "*",
                Symbol = quote.Symbol,
                Message = string.Create(CultureInfo.InvariantCulture,
                    $"{quote.Symbol} is {Math.Abs(bps):0.0} bps higher on {high.Exchange} ({high.Mid:#,0.####}) than on {low.Exchange} ({low.Mid:#,0.####}) for {lasted:0}s"),
                Time = now,
                Values = new Dictionary<string, decimal>
                {
                    [$"mid_{a.Exchange}"] = a.Mid, [$"mid_{b.Exchange}"] = b.Mid, ["bps"] = Math.Round(bps, 2),
                },
            });
        }
        return alerts;
    }

    sealed class PairState
    {
        public DateTimeOffset? DivergingSince { get; set; }
        public DateTimeOffset? LastAlert { get; set; }
    }
}
