using System.Runtime.CompilerServices;
using Kuestenlogik.Surgewave.Api.Grpc.Server;

// The gateway uses them as well, without the broker's side of the API (#145).
[assembly: TypeForwardedTo(typeof(HeaderSerializer))]
[assembly: TypeForwardedTo(typeof(ResponseStatusFactory))]
