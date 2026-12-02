using System.Globalization;
using Tapedeck.Contracts;

namespace Tapedeck.Alerts.Rules;

/// <summary>
/// Flags an exchange that has gone quiet: it sent data before, but nothing for
/// <see cref="StaleFeedOptions.AfterSeconds"/>. Raised once, and followed by a "recovered" alert
/// when data flows again. Uses the wall clock (when data arrived here), because silence has no
/// event time; so this rule is for live operation, not replay.
/// </summary>
public sealed class StaleFeedRule(StaleFeedOptions options)
{
    readonly Dictionary<string, Feed> _feeds = new(StringComparer.Ordinal);

    /// <summary>Data from <paramref name="exchange"/> arrived at <paramref name="now"/>.</summary>
    public AlertEvent? Observe(string exchange, DateTimeOffset now)
    {
        if (!_feeds.TryGetValue(exchange, out var feed)) _feeds[exchange] = feed = new Feed();
        var wasStale = feed.StaleSince;
        feed.LastSeen = now;
        feed.StaleSince = null;
        if (wasStale is not { } since) return null;

        return new AlertEvent
        {
            AlertId = $"feed_recovered:{exchange}:{now.UtcTicks}",
            Rule = "feed_recovered",
            Severity = AlertSeverity.Info,
            Exchange = exchange,
            Symbol = "*",
            Message = string.Create(CultureInfo.InvariantCulture, $"{exchange} data is flowing again after {(now - since).TotalSeconds + options.AfterSeconds:0}s of silence"),
            Time = now,
        };
    }

    /// <summary>Call periodically: returns alerts for feeds that just became stale.</summary>
    public List<AlertEvent> Check(DateTimeOffset now)
    {
        var alerts = new List<AlertEvent>();
        foreach (var (exchange, feed) in _feeds)
        {
            var silent = (now - feed.LastSeen).TotalSeconds;
            if (feed.StaleSince is not null || silent < options.AfterSeconds) continue;

            feed.StaleSince = now;
            alerts.Add(new AlertEvent
            {
                AlertId = $"stale_feed:{exchange}:{now.UtcTicks}",
                Rule = "stale_feed",
                Severity = AlertSeverity.Critical,
                Exchange = exchange,
                Symbol = "*",
                Message = string.Create(CultureInfo.InvariantCulture, $"No data from {exchange} for {silent:0}s"),
                Time = now,
                Values = new Dictionary<string, decimal> { ["silent_seconds"] = Math.Round((decimal)silent, 1) },
            });
        }
        return alerts;
    }

    sealed class Feed
    {
        public DateTimeOffset LastSeen { get; set; }
        public DateTimeOffset? StaleSince { get; set; }
    }
}
