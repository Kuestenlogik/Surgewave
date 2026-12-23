package surgewave

import (
	"cmp"
	"context"
	"fmt"
	"sync"
)

// ProducerConfig is how a producer writes. Its zero value has the defaults.
type ProducerConfig struct {
	// Acks says what a record is answered after. The default is AcksAll.
	Acks Acks
	// MaxBatchBytes is how much goes into one request; a larger record goes alone. The default is 1 MiB.
	MaxBatchBytes int
	// MaxWaitingBytes is how much may wait before Send waits too. The default is 32 MiB.
	MaxWaitingBytes int
}

// ProducerRecord is a record and where it is to go.
type ProducerRecord struct {
	Topic string
	// Partition is where the record goes. Without one the key decides, as in Kafka's clients; records without a key
	// take turns. ToPartition makes one.
	Partition *int32
	RecordToSend
}

// ToPartition is a partition for [ProducerRecord].
func ToPartition(partition int32) *int32 { return &partition }

// RecordMetadata is where a record has been written.
type RecordMetadata struct {
	Topic     string
	Partition int32
	Offset    int64
}

// Producer writes records to topics.
//
// Records for the same partition are written in the order they are sent. While a request for a partition is under way,
// the next records for it gather and go together in the one after it, so that many sends at a time are cheap without a
// delay for a single one.
type Producer struct {
	client *Client
	config ProducerConfig

	mu           sync.Mutex
	lanes        map[TopicPartition]*lane
	turns        map[string]int32
	waitingBytes int
	room         chan struct{} // closed and made anew when there is room again, or the producer is closed
	closed       bool
	sending      int
	idle         *sync.Cond
}

// lane has the records that wait for a partition. One request at a time keeps them in order.
type lane struct {
	partition TopicPartition
	waiting   []*Pending
	sending   bool
}

// Pending is a record on its way.
type Pending struct {
	record  RecordToSend
	size    int
	done    chan struct{}
	written RecordMetadata
	err     error
}

// Wait returns where the record is written, once it is. A context that ends before does not take the record back.
func (p *Pending) Wait(ctx context.Context) (RecordMetadata, error) {
	select {
	case <-p.done:
		return p.written, p.err
	case <-ctx.Done():
		return RecordMetadata{}, ctx.Err()
	}
}

// Done is closed once the record is written or has failed.
func (p *Pending) Done() <-chan struct{} { return p.done }

// NewProducer makes a producer. The client stays open when the producer is closed.
func NewProducer(client *Client, config ProducerConfig) *Producer {
	config.Acks = cmp.Or(config.Acks, AcksAll)
	config.MaxBatchBytes = cmp.Or(config.MaxBatchBytes, 1024*1024)
	config.MaxWaitingBytes = cmp.Or(config.MaxWaitingBytes, 32*1024*1024)
	p := &Producer{
		client: client, config: config, lanes: map[TopicPartition]*lane{}, turns: map[string]int32{},
		room: make(chan struct{}),
	}
	p.idle = sync.NewCond(&p.mu)
	return p
}

// Send writes a record and returns where it is.
func (p *Producer) Send(ctx context.Context, record ProducerRecord) (RecordMetadata, error) {
	pending, err := p.Enqueue(ctx, record)
	if err != nil {
		return RecordMetadata{}, err
	}
	return pending.Wait(ctx)
}

// Enqueue hands a record over, so that the next one need not wait for it to be written. The bytes of the record must
// not change until it is.
func (p *Producer) Enqueue(ctx context.Context, record ProducerRecord) (*Pending, error) {
	target := TopicPartition{Topic: record.Topic}
	if record.Partition != nil {
		target.Partition = *record.Partition
	} else {
		count, err := p.client.Partitions(ctx, record.Topic)
		if err != nil {
			return nil, err
		}
		if len(record.Key) > 0 {
			target.Partition = partitionOf(record.Key, count)
		} else {
			p.mu.Lock()
			target.Partition = p.turns[record.Topic] % count
			p.turns[record.Topic] = target.Partition + 1
			p.mu.Unlock()
		}
	}
	pending := &Pending{
		record: record.RecordToSend, size: 32 + len(record.Key) + len(record.Value), done: make(chan struct{}),
		written: RecordMetadata{Topic: target.Topic, Partition: target.Partition},
	}
	for key, value := range record.Headers {
		pending.size += 8 + len(key) + len(value)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	for !p.closed && p.waitingBytes > 0 && p.waitingBytes+pending.size > p.config.MaxWaitingBytes {
		room := p.room
		p.mu.Unlock()
		var err error
		select {
		case <-room:
		case <-ctx.Done():
			err = ctx.Err()
		}
		p.mu.Lock()
		if err != nil {
			return nil, err
		}
	}
	if p.closed {
		return nil, fmt.Errorf("the producer is %w", ErrClosed)
	}
	p.waitingBytes += pending.size
	l := p.lanes[target]
	if l == nil {
		l = &lane{partition: target}
		p.lanes[target] = l
	}
	l.waiting = append(l.waiting, pending)
	if !l.sending {
		l.sending = true
		p.sending++
		go p.sendAll(l)
	}
	return pending, nil
}

// Flush waits until everything handed over so far is written or has failed.
func (p *Producer) Flush() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.sending > 0 {
		p.idle.Wait()
	}
}

// Close writes what waits, and takes nothing more.
func (p *Producer) Close() error {
	p.mu.Lock()
	p.closed = true
	p.thereIsRoom()
	p.mu.Unlock()
	p.Flush()
	return nil
}

func (p *Producer) thereIsRoom() {
	close(p.room)
	p.room = make(chan struct{})
}

func (p *Producer) sendAll(l *lane) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(l.waiting) > 0 {
		n, size := 1, l.waiting[0].size
		for n < len(l.waiting) && size+l.waiting[n].size <= p.config.MaxBatchBytes {
			size += l.waiting[n].size
			n++
		}
		batch := l.waiting[:n:n]
		l.waiting = l.waiting[n:]
		p.mu.Unlock()
		p.send(l.partition, batch)
		p.mu.Lock()
		p.waitingBytes -= size
		p.thereIsRoom()
	}
	l.sending = false
	l.waiting = nil
	if p.sending--; p.sending == 0 {
		p.idle.Broadcast()
	}
}

func (p *Producer) send(target TopicPartition, batch []*Pending) {
	records := make([]RecordToSend, len(batch))
	for i, one := range batch {
		records[i] = one.record
	}
	// Bounded by the client's own timeout: the callers' contexts end their waiting, not the request they share.
	first, err := p.client.Produce(context.Background(), target.Topic, target.Partition, records, p.config.Acks)
	// Refused as a whole because of one of its records, with none of them written.
	if code := codeOf(err); len(batch) > 1 && (code == MessageTooLarge || code == InvalidRecord) {
		for i := range batch {
			p.send(target, batch[i:i+1])
		}
		return
	}
	for i, one := range batch {
		one.written.Offset, one.err = first+int64(i), err
		if err != nil {
			one.written = RecordMetadata{}
		}
		close(one.done)
	}
}
