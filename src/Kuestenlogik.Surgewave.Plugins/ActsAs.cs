namespace Kuestenlogik.Surgewave.Plugins;

/// <summary>
/// Says with which HTTP verb a request is to be judged where its own does not tell a reading from a changing one. A
/// broker whose REST API asks for a token takes any caller for a <c>GET</c> and the required role for everything else.
/// </summary>
/// <remarks>
/// As metadata of an endpoint it holds for its requests: a WebSocket is opened with a <c>GET</c> also where records
/// are written over it. As a feature of an <c>HttpContext</c> it holds for that request, and goes before the metadata.
/// </remarks>
/// <param name="Verb">The HTTP verb.</param>
public sealed record ActsAs(string Verb);
