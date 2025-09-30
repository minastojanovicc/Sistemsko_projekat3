using System;
using System.Collections.Concurrent;
using System.Net;
using System.Reactive.Linq;
using System.Reactive.Subjects;
using System.Text;

namespace GitHubRxServer
{

    class Program
    {
        static void Main(string[] args)
        {
            var cts = new CancellationTokenSource();
            var server = new HTTPServer("localhost", 5050);

            // Pokretanje servera u pozadini
            Task.Run(() => server.Start(cts.Token));

            Console.WriteLine("Server started at http://localhost:5050. Press ESC to stop...");

            // ESC petlja
            while (Console.ReadKey(intercept: true).Key != ConsoleKey.Escape) ;

            cts.Cancel();
            Console.WriteLine("Server stopped.");
        }
    }
}
