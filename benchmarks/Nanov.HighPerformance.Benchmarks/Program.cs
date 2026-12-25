namespace Nanov.HighPerformance.Benchmarks;


using BenchmarkDotNet.Running;

public static class Program {
  public static int Main(string[] args) {
    if (args is ["--probe", ..]) {
      ActorUtilizationProbe.Run(args.Length > 1 ? Array.ConvertAll(args[1..], int.Parse) : null);
      return 0;
    }

    if (args is ["--mp", ..]) {
      MultiProducerProbe.Run(args.Length > 1 ? Array.ConvertAll(args[1..], int.Parse) : null);
      return 0;
    }

    if (args is ["--dispatcher", ..]) {
      DispatcherProbe.Run(args[1..]);
      return 0;
    }

    var summaries = BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args).ToArray();

    // BenchmarkDotNet reports a benchmark that threw as NA and returns normally; fail the process, so CI
    // sees it. A filter that matched nothing is a failure too (--list returns no summaries by design).
    if (summaries.Length == 0)
      return args.Contains("--filter") && !args.Contains("--list") ? 1 : 0;
    return summaries.Any(s => s.HasCriticalValidationErrors || s.Reports.Any(r => !r.Success)) ? 1 : 0;
  }
}
