using Kuestenlogik.Surgewave.Client;

// Building a Kafka client reaches no broker; what counts is that its type is still there to be made.
await using var client = await SurgewaveClient.Create("127.0.0.1:1").UseKafkaProtocol().BuildAsync();
var name = client.GetType().FullName;
Console.WriteLine(name);
return name == "Kuestenlogik.Surgewave.Client.Kafka.KafkaClient" ? 0 : 1;
