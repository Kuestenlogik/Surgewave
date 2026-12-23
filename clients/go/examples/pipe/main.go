// Pipe writes lines of standard input to a topic, or the records of a topic to standard output.
//
//	echo "4711<TAB>new" | go run ./examples/pipe produce orders
//	go run ./examples/pipe consume orders billing
//
// The broker is that of the environment variable SURGEWAVE_BOOTSTRAP, or localhost:9092.
package main

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	surgewave "github.com/Kuestenlogik/Surgewave/clients/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	client, err := surgewave.Connect(ctx, cmp.Or(os.Getenv("SURGEWAVE_BOOTSTRAP"), "localhost:9092"), surgewave.Config{})
	if err != nil {
		return err
	}
	defer client.Close()
	switch {
	case len(args) == 2 && args[0] == "produce":
		return produce(ctx, client, args[1])
	case len(args) == 3 && args[0] == "consume":
		return consume(ctx, client, args[1], args[2])
	}
	return errors.New("usage: pipe produce <topic> | consume <topic> <group>")
}

func produce(ctx context.Context, client *surgewave.Client, topic string) error {
	producer := surgewave.NewProducer(client, surgewave.ProducerConfig{})
	defer producer.Close()
	var sent []*surgewave.Pending
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		key, value, _ := strings.Cut(lines.Text(), "\t")
		pending, err := producer.Enqueue(ctx, surgewave.ProducerRecord{
			Topic: topic, RecordToSend: surgewave.RecordToSend{Key: []byte(key), Value: []byte(value)},
		})
		if err != nil {
			return err
		}
		sent = append(sent, pending)
	}
	for _, pending := range sent {
		written, err := pending.Wait(ctx)
		if err != nil {
			return err
		}
		fmt.Println(written.Partition, written.Offset)
	}
	return lines.Err()
}

func consume(ctx context.Context, client *surgewave.Client, topic, group string) error {
	consumer, err := surgewave.NewConsumer(client, surgewave.ConsumerConfig{
		Topics: []string{topic}, Group: group, Start: surgewave.Earliest,
	})
	if err != nil {
		return err
	}
	defer consumer.Close()
	for {
		records, err := consumer.Poll(ctx, 500)
		if err != nil {
			return err
		}
		for _, record := range records {
			fmt.Printf("%d\t%d\t%s\t%s\n", record.Partition, record.Offset, record.Key, record.Value)
		}
	}
}
