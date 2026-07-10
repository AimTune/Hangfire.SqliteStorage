using System.Reflection;
using Hangfire.Dashboard;

namespace WebSample;

/// <summary>
/// Injects a small script into the Hangfire dashboard's JS bundle that refreshes
/// job list tables in place every few seconds. Out of the box the dashboard only
/// live-updates the sidebar counters via stats polling; the tables themselves
/// are static until the page is reloaded manually.
/// </summary>
public static class DashboardAutoRefresh
{
    private const string Script = """
        ;(function () {
            var INTERVAL = __INTERVAL__;
            var refreshing = false;

            setInterval(function () {
                if (refreshing || document.hidden) return;

                // Don't clobber an in-progress bulk selection (requeue/delete).
                if (document.querySelector("input[name='jobs[]']:checked")) return;

                var container = document.querySelector('.js-jobs-list') || document.querySelector('.table-responsive');
                if (!container) return;

                refreshing = true;
                fetch(window.location.href, {
                    headers: { 'X-Requested-With': 'XMLHttpRequest' },
                    credentials: 'same-origin'
                })
                .then(function (response) { return response.ok ? response.text() : null; })
                .then(function (html) {
                    if (!html) return;
                    var doc = new DOMParser().parseFromString(html, 'text/html');
                    var fresh = doc.querySelector('.js-jobs-list') || doc.querySelector('.table-responsive');
                    var current = document.querySelector('.js-jobs-list') || document.querySelector('.table-responsive');
                    if (fresh && current && fresh.innerHTML !== current.innerHTML) {
                        current.innerHTML = fresh.innerHTML;
                    }
                })
                .catch(function () { /* transient error; retry on the next tick */ })
                .then(function () { refreshing = false; });
            }, INTERVAL);
        })();
        """;

    /// <summary>
    /// Call once at startup, after Hangfire configuration (UseConsole etc.) and
    /// before the first dashboard request.
    /// </summary>
    public static void Enable(TimeSpan? interval = null)
    {
        var milliseconds = (int)(interval ?? TimeSpan.FromSeconds(3)).TotalMilliseconds;
        var script = Script.Replace("__INTERVAL__", milliseconds.ToString());
        AppendToRoute("/js[0-9]+", new InlineScriptDispatcher(script));
    }

    /// <summary>
    /// RouteCollection has no public append and FindDispatcher returns the FIRST
    /// matching route, so adding a second entry with the same template is never
    /// reached. Replace the existing js bundle entry with a sequential wrapper —
    /// the same technique Hangfire.Console uses internally.
    /// </summary>
    private static void AppendToRoute(string pathTemplate, IDashboardDispatcher dispatcher)
    {
        var field = typeof(Hangfire.Dashboard.RouteCollection).GetField("_dispatchers", BindingFlags.NonPublic | BindingFlags.Instance)
            ?? throw new InvalidOperationException("RouteCollection internals changed; cannot extend the dashboard bundle.");
        var list = (List<Tuple<string, IDashboardDispatcher>>)field.GetValue(DashboardRoutes.Routes)!;

        for (var i = 0; i < list.Count; i++)
        {
            if (list[i].Item1 == pathTemplate)
            {
                list[i] = Tuple.Create(pathTemplate, (IDashboardDispatcher)new SequentialDispatcher(list[i].Item2, dispatcher));
                return;
            }
        }

        list.Add(Tuple.Create(pathTemplate, dispatcher));
    }

    private sealed class SequentialDispatcher : IDashboardDispatcher
    {
        private readonly IDashboardDispatcher[] _dispatchers;

        public SequentialDispatcher(params IDashboardDispatcher[] dispatchers)
        {
            _dispatchers = dispatchers;
        }

        public async Task Dispatch(DashboardContext context)
        {
            foreach (var dispatcher in _dispatchers)
            {
                await dispatcher.Dispatch(context);
            }
        }
    }

    private sealed class InlineScriptDispatcher : IDashboardDispatcher
    {
        private readonly string _content;

        public InlineScriptDispatcher(string content)
        {
            _content = content;
        }

        public async Task Dispatch(DashboardContext context)
        {
            await context.Response.WriteAsync("\n" + _content);
        }
    }
}
