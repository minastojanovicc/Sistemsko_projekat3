using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Reactive.Concurrency;
using System.Reactive.Disposables;
using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

namespace GitHubRxServer
{
    public class HTTPServer
    {
        private readonly int defaultPageSize = 5;

        private static object fileWriteLock = new object();
        private static readonly string loggFileName = "Log.txt";

        private string address;
        private short Port;
        private ObservableListener listener;


        public HTTPServer(string address, short port = 5050)
        {
            this.Port = port;
            this.address = address;
            this.listener = new ObservableListener(address, port);
        }

        public void Start(System.Threading.CancellationToken token)
        {
            var listenSub = listener
                .SubscribeOn(TaskPoolScheduler.Default)
                .Subscribe(async context =>
                {
                    await HandleRequest(context);  // OnNext in ObserverListener to process HTTP request
                });

            token.Register(() =>
            {
                Console.WriteLine("[INFO] Cancellation requested -> stopping listener...");
                listenSub.Dispose();
            });
        }

        public async Task HandleRequest(HttpListenerContext context)
        {
            string topic = string.Empty;
            string language = string.Empty;
            int minSize = 0;
            int minStars = 0;
            int minForks = 0;
            int pagination = 0;
            int pageNum = 0;
            int pageSizePom = 10;
            bool valid = true;
            
            if (context.Request.HttpMethod != "GET")  valid = false;

            if (context.Request.RawUrl == null || string.IsNullOrEmpty(context.Request.QueryString.ToString()))
            {
                valid = false;
            }
            else
            {
                var qs = context.Request.QueryString;
                if (!string.IsNullOrEmpty(qs["topic"]) && !string.IsNullOrEmpty(qs["language"]))
                {
                    topic = qs["topic"];
                    language= qs["language"];
                    int.TryParse(qs["size"], out minSize);
                    int.TryParse(qs["stars"], out minStars);
                    int.TryParse(qs["forks"], out minForks);
                    int.TryParse(qs["pging"], out pagination);
                    if (pagination == 1)
                    {
                        pageSizePom = defaultPageSize;
                        int.TryParse(qs["pg"], out pageNum);
                        if (pageNum == 0) pageNum = 1;
                    }
                    else
                    {
                        pageNum = -1;
                        pageSizePom = 10;
                    }
                }
                else
                {
                    valid = false;
                }
            }

            if (valid)
            {
                LogMessage("REQUEST", $"{context.Request.HttpMethod} {context.Request.RawUrl}", ConsoleColor.Yellow);

                var request = new Request
                {
                    Topic = topic,
                    Language = language,
                    Size = minSize,
                    Stars = minStars,
                    Forks = minForks,
                    pageNum = pageNum,
                    pageSize = pageSizePom
                };

                // Cache check

                if (ConcurrentCache.ReturnIfExists(request, out var cachedRepos))
                {
                    LogMessage("CACHE HIT", $"Request served from cache", ConsoleColor.Cyan);

                    string reply = "";
                    foreach (var repo in cachedRepos)
                    {
                        reply += $"Name:{repo.Name}\nAuthor:{repo.Author}\nDescription:{repo.Description}\nSize:{repo.Size}\nStars:{repo.Stars}\nForks:{repo.Forks}\n";

                        if (repo.Contributors.Any())
                        {
                            reply += "Contributors:\n";
                            foreach (var c in repo.Contributors)
                            {
                                reply += $"- {c.Contributor}: {c.Commits} commits\n";
                            }
                        }
                        reply += "\n\n";
                    }

                    Response(200, context, reply.Length, reply);
                    return;
                }

                var repoStream = new GitHubRepoStream(); //IObservable

                var observer = new GitHubRepoObserver("Observer", context, this);//njegov observer

                var filteredStream = repoStream.Where(r =>
                     r.Size > minSize && r.Forks > minForks && r.Stars > minStars);

                var subscription = filteredStream
                    .SubscribeOn(Scheduler.Default)
                    .Subscribe(observer);

                await repoStream.GetGitHubRepos(request, this);
                subscription.Dispose();
            }
            else
            {
                if (context.Request.RawUrl != "/favicon.ico")
                {
                    await Log(false, false, context.Request);
                    Response(400, context);
                }
            }
        }

        public static async Task Response(int responseCode, HttpListenerContext context, int len = 0, string? content = null)
        {
            string body = string.Empty;
            var response = context.Response;
            response.StatusCode = responseCode;

            if (responseCode == 400)
            {
                response.ContentType = "text/html";
                body = "<h1>Bad Request</h1>";
            }
            else if (responseCode == 404)
            {
                response.ContentType = "text/html";
                body = "<h1>Not Found</h1>";
            }
            else if (responseCode == 200)
            {
                response.ContentType = "text/plain";
                body = content ?? "";
            }

            try
            {
                var buffer = Encoding.UTF8.GetBytes(body);
                response.ContentLength64 = buffer.Length;
                await response.OutputStream.WriteAsync(buffer, 0, buffer.Length);
                response.Close();

                LogMessage("RESPONSE", $"{response.StatusCode} {response.StatusDescription}", ConsoleColor.Green);

            }
            catch (Exception e)
            {
                LogMessage("ERROR", $"Response failed: {e.Message}", ConsoleColor.Red);
            }
        }


        public static async Task Log(bool valid, bool successful, HttpListenerRequest request)
        {
            var sb = new StringBuilder();

            if (!valid)
                sb.AppendLine($"--Invalid request received at {DateTime.Now}");
            else if (valid && successful)
                sb.AppendLine($"--Valid request received at {DateTime.Now}");
            else
                sb.AppendLine($"--Unknown error at {DateTime.Now}");

            sb.AppendLine($"Request: {request.HttpMethod} {request.RawUrl} {request.ProtocolVersion}");
            if (request.AcceptTypes != null)
                sb.AppendLine("Accept: " + string.Join(" ", request.AcceptTypes));
            sb.AppendLine();

            lock (fileWriteLock)
            {
                File.AppendAllText(loggFileName, sb.ToString());
            }

            await Task.CompletedTask;
        }

        public static void LogMessage(string type, string message, ConsoleColor color = ConsoleColor.White)
        {
            lock (fileWriteLock)
            {
                // Konzola
                Console.ForegroundColor = color;
                Console.WriteLine($"[{DateTime.Now:HH:mm:ss}] [{type}] {message}");
                Console.ResetColor();

                // Fajl
                var logLine = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] [{type}] {message}\n";
                File.AppendAllText(loggFileName, logLine);
            }
        }
    }

    public class Request : IEquatable<Request>
    {
        public string Topic { get; set; } = string.Empty;
        public string Language { get; set; } = string.Empty;
        public int Size { get; set; }
        public int Stars { get; set; }
        public int Forks { get; set; }
        public int pageSize { get; set; }
        public int pageNum { get; set; }

        public bool Equals(Request? other)
        {
            if (other is null) return false;
            return Topic == other.Topic &&
                   Language == other.Language &&
                   Size == other.Size &&
                   Stars == other.Stars &&
                   Forks == other.Forks &&
                   pageSize == other.pageSize &&
                   pageNum == other.pageNum;
        }

        public override bool Equals(object? obj) => Equals(obj as Request);

        public override int GetHashCode() =>
            HashCode.Combine(Topic, Language, Size, Stars, Forks, pageSize, pageNum);
    }
    public class ConcurrentCache
    {
        private static ConcurrentDictionary<Request, List<GitHubRepo>> cache = new ConcurrentDictionary<Request, List<GitHubRepo>>();

        public static void UpdateValue(Request key, List<GitHubRepo> newValue)
        {
            cache.AddOrUpdate(key, newValue, (k, oldValue) => newValue);
        }

        public static void RemoveKey(Request key)
        {
            cache.TryRemove(key, out _);
        }

        public static bool ReturnIfExists(Request key, out List<GitHubRepo> repos)
        {
            return cache.TryGetValue(key, out repos);
        }

        public static bool TryAdd(Request key, List<GitHubRepo> r)
        {
            return cache.TryAdd(key, r);
        }
    }

    public class ObservableListener : IObservable<HttpListenerContext>
    {
        private readonly IScheduler scheduler = ThreadPoolScheduler.Instance;
        private readonly short port;
        private readonly HttpListener listener;
        private readonly string address;

        public ObservableListener(string address, short port = 5050)
        {
            this.address = address;
            this.port = port;
            listener = new HttpListener();
            listener.Prefixes.Add("http://" + address + ":" + port + "/");
        }

        public IDisposable Subscribe(IObserver<HttpListenerContext> observer)
        {
            var cts = new CancellationTokenSource();
            listener.Start();

            Task.Run(async () =>
            {
                try
                {
                    while (!cts.Token.IsCancellationRequested)
                    {
                        var ctx = await listener.GetContextAsync();
                        scheduler.Schedule(() => observer.OnNext(ctx));
                    }
                }
                catch (HttpListenerException)
                {
                    observer.OnCompleted();
                }
                catch (Exception ex)
                {
                    observer.OnError(ex);
                }
            }, cts.Token);

            return Disposable.Create(() =>
            {
                cts.Cancel();
                listener.Close();
            });
        }
    }
}
