using System;

namespace SqliteStorage.Hangfire.Internal
{
    /// <summary>
    /// All timestamps in this storage are persisted as milliseconds since the Unix
    /// epoch (UTC), stored in INTEGER columns. Compared to TEXT dates this avoids
    /// parsing/precision/timezone pitfalls entirely, makes range comparisons plain
    /// integer comparisons (fast and index-friendly), and keeps rows small.
    /// </summary>
    internal static class Epoch
    {
        private static readonly DateTime UnixEpoch = new DateTime(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);

        /// <summary>Current UTC time as epoch milliseconds.</summary>
        public static long NowMs => ToMs(DateTime.UtcNow);

        /// <summary>
        /// Converts a DateTime to epoch milliseconds. Unspecified/local kinds are
        /// normalized through ToUniversalTime first, so callers can pass whatever
        /// Hangfire hands them.
        /// </summary>
        public static long ToMs(DateTime value)
        {
            return (long)(value.ToUniversalTime() - UnixEpoch).TotalMilliseconds;
        }

        /// <summary>Converts epoch milliseconds back to a UTC DateTime.</summary>
        public static DateTime ToUtcDateTime(long milliseconds)
        {
            return UnixEpoch.AddMilliseconds(milliseconds);
        }
    }
}
