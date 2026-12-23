// Package surgewave is a client of Surgewave brokers. It speaks their native protocol and needs nothing but the
// standard library.
//
//	client, err := surgewave.Connect(ctx, "localhost:9092", surgewave.Config{})
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	producer := surgewave.NewProducer(client, surgewave.ProducerConfig{})
//	defer producer.Close()
//	written, err := producer.Send(ctx, surgewave.ProducerRecord{Topic: "orders", Key: []byte("4711"), Value: []byte("new")})
//
//	consumer, err := surgewave.NewConsumer(client, surgewave.ConsumerConfig{
//		Topics: []string{"orders"}, Group: "billing", Start: surgewave.Earliest,
//	})
//	defer consumer.Close()
//	for {
//		records, err := consumer.Poll(ctx, 500)
//		…
//	}
//
// A [Client], a [Producer] and a [Consumer] may be used by several goroutines at a time.
package surgewave
