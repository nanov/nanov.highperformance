namespace Nanov.HighPerformance.Benchmarks;


using BenchmarkDotNet.Running;

public static class Program {
  public static void Main(string[] args) {
    if (args is ["--probe", ..]) {
      ActorUtilizationProbe.Run(args.Length > 1 ? Array.ConvertAll(args[1..], int.Parse) : null);
      return;
    }

    if (args is ["--mp", ..]) {
      MultiProducerProbe.Run(args.Length > 1 ? Array.ConvertAll(args[1..], int.Parse) : null);
      return;
    }

    BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
  }
}
