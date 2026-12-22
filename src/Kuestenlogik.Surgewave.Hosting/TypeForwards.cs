using System.Runtime.CompilerServices;
using Kuestenlogik.Surgewave.Hosting;

// Their own package without a broker (#146).
[assembly: TypeForwardedTo(typeof(SurgewaveClientExtensions))]
[assembly: TypeForwardedTo(typeof(ISurgewaveProducerFactory<,>))]
