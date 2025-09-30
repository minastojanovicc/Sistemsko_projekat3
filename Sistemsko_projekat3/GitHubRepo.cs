using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Reactive.Concurrency;
using System.Reactive.Subjects;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Newtonsoft.Json;

namespace GitHubRxServer
{
    public class GitHubRepo
    {
        public string Name = string.Empty;
        public string Author = string.Empty;
        public string Description = string.Empty;
        public int Size;
        public int Stars;
        public int Forks;
        public List<(string Contributor, int Commits)> Contributors { get; set; } = new();
    }

    public class GitHubRepoStream : IObservable<GitHubRepo>
    {
        private readonly Subject<GitHubRepo> gitHubRepoSubject;
        private readonly IScheduler scheduler;

        public GitHubRepoStream()
        {
            gitHubRepoSubject = new Subject<GitHubRepo>();
            scheduler = TaskPoolScheduler.Default;
        }

        public async Task GetGitHubRepos(Request r, HTTPServer server)
        {      
            using var client = new HttpClient();
            client.DefaultRequestHeaders.Accept.Add(
                new System.Net.Http.Headers.MediaTypeWithQualityHeaderValue("application/json"));
            client.DefaultRequestHeaders.UserAgent.TryParseAdd("request");

            string query = $"topic:{r.Topic}+language:{r.Language}";

            if (r.Stars > 0)
                query += $"+stars:>={r.Stars}";
            if (r.Forks > 0)
                query += $"+forks:>={r.Forks}";
            if (r.Size > 0)
                query += $"+size:>={r.Size}";

            string pageUrl;

            if (r.pageNum == -1)
            {
                pageUrl = $"&per_page=10&page=1"; // max 10
            }
            else
            {
                pageUrl = $"&per_page={r.pageSize}&page={r.pageNum}";
            }

            var url = $"https://api.github.com/search/repositories?q={query}{pageUrl}";

            try
            {    
                var response = await client.GetAsync(url);
                response.EnsureSuccessStatusCode();
                var content = await response.Content.ReadAsStringAsync();
                var repos = JsonConvert.DeserializeObject<dynamic>(content).items;

                List<GitHubRepo> listOfRepos = new List<GitHubRepo>();

                foreach (var re in repos)
                {
                    string owner = re.owner.login;
                    string repoName = re.name;

                    var newRepo = new GitHubRepo
                    {
                        Name = repoName,
                        Author = owner,
                        Description = re.description,
                        Forks = re.forks_count,
                        Size = re.size,
                        Stars = re.stargazers_count,
                    };

                    // get authors and commit numbers

                    var contribUrl = $"https://api.github.com/repos/{owner}/{repoName}/contributors";
                    var contribResponse = await client.GetAsync(contribUrl);
                    if (contribResponse.IsSuccessStatusCode)
                    {
                        var contribContent = await contribResponse.Content.ReadAsStringAsync();
                        var contributors = JsonConvert.DeserializeObject<dynamic>(contribContent);

                        foreach (var c in contributors)
                        {
                            string contributor = c.login;
                            int commits = c.contributions;
                            newRepo.Contributors.Add((contributor, commits));
                        }
                    }

                    listOfRepos.Add(newRepo);
                    gitHubRepoSubject.OnNext(newRepo);
                }

                ConcurrentCache.TryAdd(r, listOfRepos);
                gitHubRepoSubject.OnCompleted();
            }
            catch (Exception ex)
            {
                HTTPServer.LogMessage("ERROR", $"GitHub API failed: {ex.Message}", ConsoleColor.Red);
                gitHubRepoSubject.OnError(ex);
            }
        }


        public IDisposable Subscribe(IObserver<GitHubRepo> observer)
        {
            return gitHubRepoSubject.Subscribe(observer);
        }
    }

    public class GitHubRepoObserver : IObserver<GitHubRepo>
    {
        private readonly string name;
        private string reply = string.Empty;
        private readonly HttpListenerContext context;
        private readonly IScheduler scheduler;
        private readonly HTTPServer server;

        public GitHubRepoObserver(string name, HttpListenerContext c, HTTPServer server)
        {
            name = name;
            context = c;
            scheduler = TaskPoolScheduler.Default;
            server = server;
        }
        public void OnNext(GitHubRepo repo)
        {
            reply += $"Name:{repo.Name}\nAuthor:{repo.Author}\nDescription:{repo.Description}\nSize:{repo.Size}\nStars:{repo.Stars}\n" +
                $"Forks:{repo.Forks}\n";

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
        public void OnError(Exception ex)
        {
            Console.WriteLine("Error");
        }
        public void OnCompleted()
        {
   
            if (reply == string.Empty)
            {
                HTTPServer.Response(404, context);
                HTTPServer.LogMessage("RESPONSE", "404 Not Found");
            }
            else
            {
                HTTPServer.Response(200, context, reply.Length, reply);
 //               HTTPServer.LogMessage("RESPONSE", "200 OK");
            }
            Task t = HTTPServer.Log(true, true, context.Request);
        }
    }
}
