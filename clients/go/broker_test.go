package surgewave

// The client against running brokers, which clients/testing/with-brokers.mjs starts.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func server(t *testing.T, name string) string {
	t.Helper()
	address := os.Getenv(name)
	if address == "" {
		t.Skipf("%s is not set: run the tests with clients/testing/with-brokers.mjs", name)
	}
	return address
}

func newName() string {
	random := make([]byte, 6)
	rand.Read(random)
	return "go-" + hex.EncodeToString(random)
}

func setup(t *testing.T, brokers string, topic TopicConfig) (*Client, string) {
	t.Helper()
	t.Parallel()
	client := connect(t, server(t, brokers), Config{})
	name := newName()
	must(t, client.CreateTopic(t.Context(), name, topic))
	return client, name
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func consume(t *testing.T, client *Client, config ConsumerConfig) *Consumer {
	t.Helper()
	consumer, err := NewConsumer(client, config)
	must(t, err)
	t.Cleanup(func() { consumer.Close() })
	return consumer
}

func read(t *testing.T, consumer *Consumer, count int) []Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	var records []Record
	for len(records) < count {
		more, err := consumer.Poll(ctx, 500)
		if err != nil {
			t.Fatalf("%d of %d records: %v", len(records), count, err)
		}
		records = append(records, more...)
	}
	return records
}

// nothing polls for a while and expects no record.
func nothing(t *testing.T, consumer *Consumer, wait time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	if records, err := consumer.Poll(ctx, 500); len(records) > 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read %d records, %v", len(records), err)
	}
}

func values(records []Record) []string {
	out := make([]string, len(records))
	for i, record := range records {
		out[i] = string(record.Value)
	}
	return out
}

func write(t *testing.T, client *Client, topic string, partition int32, texts ...string) {
	t.Helper()
	for _, text := range texts {
		_, err := client.Produce(t.Context(), topic, partition, []RecordToSend{{Value: []byte(text)}}, AcksAll)
		must(t, err)
	}
}

func TestARecordComesBackAsItWasSent(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Partitions: 2})
	producer := NewProducer(client, ProducerConfig{})
	at := time.UnixMilli(1_700_000_000_123)
	written, err := producer.Send(t.Context(), ProducerRecord{
		Topic: topic, Partition: ToPartition(1),
		RecordToSend: RecordToSend{
			Key: []byte("key"), Value: []byte("value"), Headers: map[string][]byte{"a": []byte("1"), "empty": {}}, Timestamp: at,
		},
	})
	if err != nil || written != (RecordMetadata{topic, 1, 0}) {
		t.Fatalf("%v, %v", written, err)
	}
	_, err = producer.Send(t.Context(), ProducerRecord{Topic: topic, Partition: ToPartition(1), RecordToSend: RecordToSend{Value: []byte{}}})
	must(t, err)

	// At least one batch is read, however little is asked for.
	fetched, err := client.Fetch(t.Context(), topic, 1, 0, FetchOptions{MaxBytes: 1})
	if err != nil || len(fetched.Records) == 0 {
		t.Fatalf("%v, %v", fetched, err)
	}
	fetched, err = client.Fetch(t.Context(), topic, 1, 0, FetchOptions{})
	if err != nil || len(fetched.Records) != 2 || fetched.HighWatermark != 2 || fetched.NextOffset != 2 {
		t.Fatalf("%v, %v", fetched, err)
	}
	first, second := fetched.Records[0], fetched.Records[1]
	if string(first.Key) != "key" || string(first.Value) != "value" || !first.Timestamp.Equal(at) ||
		string(first.Headers["a"]) != "1" || first.Headers["empty"] == nil || len(first.Headers) != 2 {
		t.Errorf("read %v", first)
	}
	if second.Key != nil || second.Value != nil || second.Headers != nil || !second.Timestamp.After(at) {
		t.Errorf("read %v", second)
	}
}

func TestALargeAnswerComesCompressedAndWhole(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{})
	producer := NewProducer(client, ProducerConfig{})
	var sent []string
	for i := range 40 {
		random := make([]byte, 64)
		rand.Read(random)
		value := append(bytes.Repeat([]byte("surgewave "), 2000), random...)
		sent = append(sent, string(value))
		_, err := producer.Enqueue(t.Context(), ProducerRecord{Topic: topic, RecordToSend: RecordToSend{Key: []byte{byte(i)}, Value: value}})
		must(t, err)
	}
	must(t, producer.Close())
	consumer := consume(t, client, ConsumerConfig{Topics: []string{topic}, Start: Earliest})
	if got := values(read(t, consumer, 40)); !slices.Equal(got, sent) {
		t.Error("the values are not what was sent")
	}
}

func TestSendsStayInOrder(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Partitions: 3})
	producer := NewProducer(client, ProducerConfig{Acks: AcksLeader, MaxBatchBytes: 2000, MaxWaitingBytes: 10_000})
	var sending sync.WaitGroup
	for sender := range 10 {
		sending.Go(func() {
			key := []byte("k" + strconv.Itoa(sender))
			for i := range 300 {
				pending, err := producer.Enqueue(t.Context(), ProducerRecord{
					Topic: topic, RecordToSend: RecordToSend{Key: key, Value: []byte(strconv.Itoa(i))},
				})
				if err != nil {
					t.Error(err)
					return
				}
				if i == 299 {
					if written, err := pending.Wait(t.Context()); err != nil || written.Partition != partitionOf(key, 3) {
						t.Errorf("%v, %v", written, err)
					}
				}
			}
		})
	}
	sending.Wait()
	next := map[string]int{}
	for _, record := range read(t, consume(t, client, ConsumerConfig{Topics: []string{topic}, Start: Earliest}), 3000) {
		if got, _ := strconv.Atoi(string(record.Value)); got != next[string(record.Key)] {
			t.Fatalf("%s: %d where %d comes next", record.Key, got, next[string(record.Key)])
		}
		next[string(record.Key)]++
	}
}

func TestATopicIsMadeByABrokerThatMakesThem(t *testing.T) {
	t.Parallel()
	producer := NewProducer(connect(t, server(t, "SURGEWAVE_BOOTSTRAP"), Config{}), ProducerConfig{})
	topic := newName()
	var partitions []int32
	for range 6 {
		written, err := producer.Send(t.Context(), ProducerRecord{Topic: topic, RecordToSend: RecordToSend{Value: []byte("x")}})
		must(t, err)
		partitions = append(partitions, written.Partition)
	}
	if !slices.Equal(partitions, []int32{0, 1, 2, 0, 1, 2}) {
		t.Errorf("written to %v", partitions)
	}
}

func TestATopicNobodyMadeIsAnErrorWhereTheyAreNotMade(t *testing.T) {
	t.Parallel()
	producer := NewProducer(connect(t, server(t, "SURGEWAVE_CLUSTER"), Config{}), ProducerConfig{})
	if _, err := producer.Send(t.Context(), ProducerRecord{Topic: newName()}); codeOf(err) != TopicNotFound {
		t.Errorf("%v", err)
	}
}

func TestTheOffsetOfATimeIsFound(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{})
	for i := range int64(3) {
		record := RecordToSend{Value: []byte("x"), Timestamp: time.UnixMilli(1_700_000_000_000 + i*1000)}
		_, err := client.Produce(t.Context(), topic, 0, []RecordToSend{record}, AcksAll)
		must(t, err)
	}
	for timestamp, expected := range map[int64]int64{Earliest: 0, Latest: 3, 1_700_000_000_500: 1} {
		if offset, err := client.OffsetFor(t.Context(), topic, 0, timestamp); err != nil || offset != expected {
			t.Errorf("%d is at %d, %v", timestamp, offset, err)
		}
	}
}

func TestWhatTheBrokerRefusesIsSaid(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Config: map[string]string{"max.message.bytes": "1000"}})
	if err := client.CreateTopic(t.Context(), topic, TopicConfig{}); codeOf(err) == 0 {
		t.Errorf("a topic that exists: %v", err)
	}
	if _, err := client.Fetch(t.Context(), topic, 7, 0, FetchOptions{}); codeOf(err) != PartitionNotFound {
		t.Errorf("%v", err)
	}
	// One record too large does not take those beside it down.
	producer := NewProducer(client, ProducerConfig{})
	var sent []*Pending
	for _, size := range []int{5, 5000, 7} {
		pending, err := producer.Enqueue(t.Context(), ProducerRecord{Topic: topic, RecordToSend: RecordToSend{Value: make([]byte, size)}})
		must(t, err)
		sent = append(sent, pending)
	}
	for i, expected := range []ErrorCode{0, MessageTooLarge, 0} {
		if written, err := sent[i].Wait(t.Context()); codeOf(err) != expected || (err == nil && written.Offset != int64(i/2)) {
			t.Errorf("record %d: %v, %v", i, written, err)
		}
	}
	must(t, client.DeleteTopic(t.Context(), topic))
	found, err := client.Metadata(t.Context())
	if _, there := found.Topics[topic]; there || err != nil {
		t.Errorf("%s is still there, %v", topic, err)
	}
}

func TestAGroupDividesThePartitionsAndGoesOnWhereItWas(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Partitions: 4})
	for i := range int32(40) {
		write(t, client, topic, i%4, strconv.Itoa(int(i)))
	}
	config := ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest, SessionTimeout: 10 * time.Second}
	first := consume(t, client, config)
	if read(t, first, 40); len(first.Assignment()) != 4 {
		t.Fatalf("one member reads %v", first.Assignment())
	}

	second := consume(t, client, config)
	type polled struct {
		records []Record
		err     error
	}
	joining := make(chan polled, 1)
	go func() {
		records, err := second.Poll(t.Context(), 1)
		joining <- polled{records, err}
	}()
	for len(first.Assignment()) != 2 {
		nothing(t, first, 200*time.Millisecond)
	}
	for len(second.Assignment()) != 2 {
		time.Sleep(20 * time.Millisecond)
	}
	for _, partition := range second.Assignment() {
		if slices.Contains(first.Assignment(), partition) {
			t.Errorf("both read %v", partition)
		}
	}
	for partition := range int32(4) {
		write(t, client, topic, partition, fmt.Sprint("new ", partition))
	}
	got := <-joining
	must(t, got.err)
	records := append(got.records, read(t, first, 2)...)
	records = append(records, read(t, second, 1)...)
	if texts := values(records); len(texts) != 4 || !slices.Equal(slices.Compact(slices.Sorted(slices.Values(texts))), []string{"new 0", "new 1", "new 2", "new 3"}) {
		t.Errorf("read %v", texts)
	}

	must(t, second.Commit(t.Context()))
	must(t, second.Close())
	for len(first.Assignment()) != 4 {
		nothing(t, first, 200*time.Millisecond)
	}
	must(t, first.Close())
	for partition := range int32(4) {
		if offset, err := client.CommittedOffset(t.Context(), topic, topic, partition); err != nil || offset != 11 {
			t.Errorf("partition %d is read up to %d, %v", partition, offset, err)
		}
	}
	nothing(t, consume(t, client, config), 2*time.Second)
}

func TestARecordThatWasNotProcessedIsReadAgain(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{})
	write(t, client, topic, 0, "0", "1", "2")
	config := ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest}
	consumer := consume(t, client, config)
	for range 2 {
		_, err := consumer.Poll(t.Context(), 1)
		must(t, err)
	}
	must(t, consumer.Close())
	if got := values(read(t, consume(t, client, config), 2)); !slices.Equal(got, []string{"1", "2"}) {
		t.Errorf("read %v", got)
	}
}

func TestTheOffsetsAreCommittedWhileItReads(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{})
	write(t, client, topic, 0, "0", "1", "2")
	consumer := consume(t, client, ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest, CommitInterval: 200 * time.Millisecond})
	read(t, consumer, 3)
	nothing(t, consumer, time.Second)
	if offset, err := client.CommittedOffset(t.Context(), topic, topic, 0); err != nil || offset != 3 {
		t.Errorf("read up to %d, %v", offset, err)
	}
}

func TestPartitionsCanBeNamedAndPositionsMoved(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Partitions: 2})
	write(t, client, topic, 1, "0", "1", "2", "3", "4")
	partition := TopicPartition{topic, 1}
	consumer := consume(t, client, ConsumerConfig{})
	must(t, consumer.Assign(t.Context(), map[TopicPartition]int64{partition: 3}))
	if got := values(read(t, consumer, 2)); !slices.Equal(got, []string{"3", "4"}) {
		t.Errorf("read %v", got)
	}
	must(t, consumer.Seek(t.Context(), partition, 1))
	if got := values(read(t, consumer, 4)); !slices.Equal(got, []string{"1", "2", "3", "4"}) {
		t.Errorf("read %v", got)
	}
	must(t, consumer.Seek(t.Context(), partition, Earliest))
	if got := values(read(t, consumer, 5)); got[0] != "0" {
		t.Errorf("read %v", got)
	}
}

func TestAMemberFindsATopicThatIsMadeLater(t *testing.T) {
	t.Parallel()
	client, topic := connect(t, server(t, "SURGEWAVE_CLUSTER"), Config{}), newName()
	consumer := consume(t, client, ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest, SessionTimeout: 6 * time.Second})
	nothing(t, consumer, 500*time.Millisecond)
	must(t, client.CreateTopic(t.Context(), topic, TopicConfig{Partitions: 2}))
	write(t, client, topic, 1, "late")
	if got := values(read(t, consumer, 1)); got[0] != "late" {
		t.Errorf("read %v", got)
	}
}

func TestRequestsGoToTheBrokerTheyBelongTo(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_CLUSTER", TopicConfig{Partitions: 6, ReplicationFactor: 3})
	for partition := range int32(6) {
		_, err := client.Produce(t.Context(), topic, partition, make([]RecordToSend, 10), AcksAll)
		must(t, err)
	}
	found, err := client.Metadata(t.Context(), topic)
	must(t, err)
	if leaders := slices.Compact(slices.Sorted(slices.Values(found.Topics[topic]))); len(leaders) < 2 {
		t.Errorf("all partitions are led by %v", leaders)
	}
	// A client that knows nothing but one broker.
	another := connect(t, strings.Split(server(t, "SURGEWAVE_CLUSTER"), ",")[0], Config{})
	consumer := consume(t, another, ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest})
	read(t, consumer, 60)
	must(t, consumer.Commit(t.Context()))
	for partition := range int32(6) {
		if offset, err := client.CommittedOffset(t.Context(), topic, topic, partition); err != nil || offset != 10 {
			t.Errorf("partition %d is read up to %d, %v", partition, offset, err)
		}
	}
}

func TestTLSWithACertificateThatIsTrustedAndOneThatIsNot(t *testing.T) {
	t.Parallel()
	address := server(t, "SURGEWAVE_TLS")
	certificate, err := os.ReadFile(server(t, "SURGEWAVE_TLS_CA"))
	must(t, err)
	trusted := x509.NewCertPool()
	trusted.AppendCertsFromPEM(certificate)
	write(t, connect(t, address, Config{TLS: &tls.Config{RootCAs: trusted}}), newName(), 0, "x")

	_, err = Connect(t.Context(), address, Config{TLS: &tls.Config{RootCAs: x509.NewCertPool()}})
	var untrusted *tls.CertificateVerificationError
	if !errors.Is(err, ErrConnectionLost) || !errors.As(err, &untrusted) {
		t.Errorf("%v", err)
	}
}

func TestClosingEndsWhatWaits(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{})
	consumer := consume(t, client, ConsumerConfig{Topics: []string{topic}})
	waiting := make(chan error, 1)
	go func() {
		_, err := consumer.Poll(t.Context(), 1)
		waiting <- err
	}()
	time.Sleep(200 * time.Millisecond)
	must(t, consumer.Close())
	if err := <-waiting; !errors.Is(err, ErrClosed) {
		t.Errorf("a poll that waited: %v", err)
	}
	producer := NewProducer(client, ProducerConfig{})
	must(t, producer.Close())
	if _, err := producer.Send(t.Context(), ProducerRecord{Topic: topic}); !errors.Is(err, ErrClosed) {
		t.Errorf("a producer that is closed: %v", err)
	}
	must(t, client.Close())
	if _, err := client.Metadata(t.Context()); !errors.Is(err, ErrClosed) {
		t.Errorf("a client that is closed: %v", err)
	}
}

func TestAPollThatIsGivenUpDoesNotLeaveTheGroupWaiting(t *testing.T) {
	client, topic := setup(t, "SURGEWAVE_BOOTSTRAP", TopicConfig{Partitions: 2})
	write(t, client, topic, 0, "x")
	consumer := consume(t, client, ConsumerConfig{Topics: []string{topic}, Group: topic, Start: Earliest})
	deadline := time.Now().Add(10 * time.Second)
	for len(consumer.Assignment()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the group is not joined")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		consumer.Poll(ctx, 0)
		cancel()
	}
	if got := values(read(t, consumer, 1)); got[0] != "x" {
		t.Errorf("read %v", got)
	}
}
