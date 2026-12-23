package surgewave

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Acks says what a produced record is answered after.
type Acks int16

const (
	// AcksAll answers once every in-sync replica has the record. It is the default.
	AcksAll Acks = -1
	// AcksLeader answers once the leader has it.
	AcksLeader Acks = 1
)

// The timestamps that ask [Client.OffsetFor] for one end of a partition.
const (
	// Latest is the offset the next record gets.
	Latest int64 = -1
	// Earliest is the oldest record there is.
	Earliest int64 = -2
)

const (
	firstBackoff   = 50 * time.Millisecond
	longestBackoff = time.Second
)

// Config is how a client connects. Its zero value has the defaults.
type Config struct {
	// TLS is for a listener with TLS.
	TLS *tls.Config
	// ConnectTimeout bounds connecting to one broker. The default is 10 seconds.
	ConnectTimeout time.Duration
	// RequestTimeout bounds a request, looking for its broker included. The default is 30 seconds.
	RequestTimeout time.Duration
}

// Record is a record that has been read.
//
// Key, Value and the values of Headers are parts of the answer the record came in: they stay valid, and one that is
// kept keeps the whole answer in memory. The broker keeps no difference between a value that is empty and one that is
// not there: both are read as nil.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
}

// RecordToSend is a record that is to be written. Without a timestamp the broker's time is taken.
type RecordToSend struct {
	Key       []byte
	Value     []byte
	Headers   map[string][]byte
	Timestamp time.Time
}

// FetchOptions are what [Client.Fetch] may be told.
type FetchOptions struct {
	// MaxBytes is about how much is read at most. The default is 1 MiB; at least one batch is read.
	MaxBytes int32
	// MaxWait is how long the broker waits where there is nothing yet.
	MaxWait time.Duration
	// ReadUncommitted hands out the records of transactions that are not committed too.
	ReadUncommitted bool
}

// Fetched is what a partition had at an offset.
type Fetched struct {
	Records       []Record
	HighWatermark int64
	// NextOffset is where to go on reading. It is beyond the last record where records are held back from the reader.
	NextOffset int64
}

// TopicConfig is how a topic is created. Its zero value has one partition with one replica.
type TopicConfig struct {
	Partitions        int32
	ReplicationFactor int16
	Config            map[string]string
}

// ClusterMetadata are the brokers and topics of a cluster.
type ClusterMetadata struct {
	// Brokers has the address of each broker by its id.
	Brokers map[int32]string
	// Topics has the leader of each partition by the topic's name, -1 where there is none.
	Topics map[string][]int32
}

// Client is a client of a Surgewave cluster.
//
// It keeps one connection per broker, sends each request to the broker that leads the partition or coordinates the
// group, and follows when that changes. [Producer] and [Consumer] are built on it.
type Client struct {
	config    Config
	bootstrap []string

	mu           sync.Mutex
	connections  map[string]*connection
	connecting   map[string]chan struct{}
	brokers      map[int32]string
	topics       map[string][]int32
	coordinators map[string]string
	closed       bool
}

// Connect connects to one of the brokers, which are named as host:port and separated by commas. The others are found.
func Connect(ctx context.Context, bootstrap string, config Config) (*Client, error) {
	config.ConnectTimeout = cmp.Or(config.ConnectTimeout, 10*time.Second)
	config.RequestTimeout = cmp.Or(config.RequestTimeout, 30*time.Second)
	c := &Client{
		config: config, connections: map[string]*connection{}, connecting: map[string]chan struct{}{},
		brokers: map[int32]string{}, topics: map[string][]int32{}, coordinators: map[string]string{},
	}
	for server := range strings.SplitSeq(bootstrap, ",") {
		if server = strings.TrimSpace(server); server != "" {
			c.bootstrap = append(c.bootstrap, withPort(server))
		}
	}
	if len(c.bootstrap) == 0 {
		return nil, errors.New("no broker named")
	}
	if _, err := c.any(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

func withPort(server string) string {
	if _, _, err := net.SplitHostPort(server); err == nil {
		return server
	}
	return net.JoinHostPort(strings.Trim(server, "[]"), "9092")
}

// Close closes the connections; what waits for an answer fails.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	connections := slices.Collect(maps.Values(c.connections))
	clear(c.connections)
	c.mu.Unlock()
	for _, connection := range connections {
		connection.close()
	}
	return nil
}

// Metadata returns the brokers and the named topics, or all topics. A topic that does not exist is not in the answer.
func (c *Client) Metadata(ctx context.Context, topics ...string) (ClusterMetadata, error) {
	w := newWriter().count16(len(topics))
	for _, topic := range topics {
		w.string(topic)
	}
	payload, err := c.onAny(ctx, opGetMetadata, w, true)
	if err != nil {
		return ClusterMetadata{}, err
	}
	found, err := readMetadata(payload)
	if err != nil {
		return ClusterMetadata{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.brokers = maps.Clone(found.Brokers)
	if len(topics) == 0 {
		clear(c.topics)
	}
	for _, topic := range topics {
		delete(c.topics, topic)
	}
	for topic, leaders := range found.Topics {
		c.topics[topic] = slices.Clone(leaders)
	}
	return found, nil
}

func readMetadata(payload []byte) (ClusterMetadata, error) {
	r := newReader(payload)
	found := ClusterMetadata{Brokers: map[int32]string{}, Topics: map[string][]int32{}}
	for range r.count16(10) {
		id, host := r.int32(), r.string()
		found.Brokers[id] = net.JoinHostPort(host, strconv.Itoa(int(r.int32())))
	}
	for range r.count16(8) {
		r.uint16() // the topic's error; one that does not exist is left out
		topic := r.string()
		leaders := make([]int32, r.count32(10))
		for range leaders {
			r.uint16() // the partition's error, which is that it has no leader
			partition, leader := r.int32(), r.int32()
			if partition < 0 || int(partition) >= len(leaders) {
				return found, fmt.Errorf("%w: partition %d of %d", ErrProtocol, partition, len(leaders))
			}
			leaders[partition] = leader
		}
		found.Topics[topic] = leaders
	}
	return found, r.err
}

// CreateTopic creates a topic.
func (c *Client) CreateTopic(ctx context.Context, name string, config TopicConfig) error {
	w := newWriter().string(name).int32(max(config.Partitions, 1)).int16(max(config.ReplicationFactor, 1))
	w.count16(len(config.Config))
	for key, value := range config.Config {
		w.string(key).string(value)
	}
	_, err := c.onAny(ctx, opCreateTopic, w, false)
	return err
}

// DeleteTopic deletes a topic with its records.
func (c *Client) DeleteTopic(ctx context.Context, name string) error {
	_, err := c.onAny(ctx, opDeleteTopic, newWriter().string(name), false)
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.topics, name)
	return err
}

// Partitions returns how many partitions a topic has. A broker that creates topics on demand creates this one.
func (c *Client) Partitions(ctx context.Context, topic string) (int32, error) {
	leaders, err := c.leadersOf(ctx, topic)
	return int32(len(leaders)), err
}

func (c *Client) leadersOf(ctx context.Context, topic string) ([]int32, error) {
	c.mu.Lock()
	known := c.topics[topic]
	c.mu.Unlock()
	if len(known) > 0 {
		return known, nil
	}
	for asked := false; ; asked = true {
		found, err := c.Metadata(ctx, topic)
		if err != nil {
			return nil, err
		}
		if leaders := found.Topics[topic]; len(leaders) > 0 {
			return leaders, nil
		}
		if asked {
			return nil, &BrokerError{Code: TopicNotFound, Message: topic}
		}
		// The broker decides whether a topic nobody created is made here; asking for an offset has it do so.
		if _, err = c.onAny(ctx, opListOffsets, newWriter().string(topic).int32(0).int64(Latest), true); err != nil {
			return nil, err
		}
	}
}

// Produce writes records to a partition, all of them or none, and returns the offset of the first.
//
// It is not sent again once a broker may have it: a connection that ends or a time that runs out before the answer
// leaves open whether the records are written.
func (c *Client) Produce(ctx context.Context, topic string, partition int32, records []RecordToSend, acks Acks) (int64, error) {
	if len(records) == 0 {
		return 0, errors.New("no records to write")
	}
	w := newWriter().string(topic).int32(partition).int32(int32(len(records)))
	timestamps := false
	for _, record := range records {
		w.blob(record.Key).blob(record.Value).headers(record.Headers)
		timestamps = timestamps || !record.Timestamp.IsZero()
	}
	w.int16(int16(cmp.Or(acks, AcksAll)))
	if timestamps {
		for _, record := range records {
			if record.Timestamp.IsZero() {
				w.int64(-1)
			} else {
				w.int64(record.Timestamp.UnixMilli())
			}
		}
	}
	r, err := c.onLeader(ctx, topic, partition, opProduce, w, false, 0)
	if err != nil {
		return 0, err
	}
	offset := r.int64()
	return offset, r.err
}

// Fetch reads a partition from an offset.
func (c *Client) Fetch(ctx context.Context, topic string, partition int32, offset int64, options FetchOptions) (Fetched, error) {
	w := newWriter().string(topic).int32(partition).int64(offset).int32(cmp.Or(options.MaxBytes, 1024*1024))
	w.int32(int32(options.MaxWait.Milliseconds()))
	if options.ReadUncommitted {
		w.int8(0)
	} else {
		w.int8(1)
	}
	r, err := c.onLeader(ctx, topic, partition, opFetch, w, true, options.MaxWait)
	if err != nil {
		return Fetched{}, err
	}
	fetched := Fetched{HighWatermark: r.int64()}
	n := r.count32(28)
	fetched.Records = make([]Record, 0, n)
	for range n {
		record := Record{
			Topic: topic, Partition: partition, Offset: r.int64(), Timestamp: time.UnixMilli(r.int64()),
			Key: r.blob(), Value: r.blob(), Headers: r.headers(),
		}
		// The broker answers with whole batches, which may begin before the offset.
		if record.Offset >= offset {
			fetched.Records = append(fetched.Records, record)
		}
	}
	fetched.NextOffset = max(r.int64(), offset)
	return fetched, r.err
}

// OffsetFor returns the offset of the first record from a time on, in milliseconds since 1970, or that of [Earliest]
// or [Latest].
func (c *Client) OffsetFor(ctx context.Context, topic string, partition int32, timestamp int64) (int64, error) {
	w := newWriter().string(topic).int32(partition).int64(timestamp)
	r, err := c.onLeader(ctx, topic, partition, opListOffsets, w, true, 0)
	if err != nil {
		return 0, err
	}
	offset := r.int64()
	return offset, r.err
}

// CommitOffset says that a group goes on reading a partition from an offset.
func (c *Client) CommitOffset(ctx context.Context, group, topic string, partition int32, offset int64) error {
	return c.commit(ctx, group, "", -1, TopicPartition{topic, partition}, offset)
}

func (c *Client) commit(ctx context.Context, group, member string, generation int32, p TopicPartition, offset int64) error {
	w := newWriter().string(group).string(member).int32(generation).string(p.Topic).int32(p.Partition).int64(offset)
	_, err := c.onCoordinator(ctx, group, opCommitOffset, w, 0)
	return err
}

// CommittedOffset returns where a group goes on reading a partition, -1 where it has not committed.
func (c *Client) CommittedOffset(ctx context.Context, group, topic string, partition int32) (int64, error) {
	r, err := c.onCoordinator(ctx, group, opFetchOffset, newWriter().string(group).string(topic).int32(partition), 0)
	if err != nil {
		return 0, err
	}
	offset := r.int64()
	return max(offset, -1), r.err
}

func (c *Client) onLeader(
	ctx context.Context, topic string, partition int32, operation opCode, w *writer, repeatable bool, extra time.Duration,
) (*reader, error) {
	leader := func(ctx context.Context) (string, error) {
		leaders, err := c.leadersOf(ctx, topic)
		if err != nil {
			return "", err
		}
		if partition >= int32(len(leaders)) { // it may have been given more
			found, err := c.Metadata(ctx, topic)
			if err != nil {
				return "", err
			}
			leaders = found.Topics[topic]
		}
		if partition < 0 || partition >= int32(len(leaders)) {
			return "", &BrokerError{Code: PartitionNotFound, Message: fmt.Sprintf("%s-%d", topic, partition)}
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		address, known := c.brokers[leaders[partition]]
		if !known {
			return "", &BrokerError{Code: NotLeader, Message: fmt.Sprintf("%s-%d has no leader", topic, partition)}
		}
		return address, nil
	}
	forget := func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.topics, topic)
	}
	return c.send(ctx, leader, forget, operation, w, newReaderOf, repeatable, extra, TopicNotFound, PartitionNotFound)
}

func newReaderOf(payload []byte) (*reader, error) { return newReader(payload), nil }

// onCoordinator sends to the group's coordinator; the answer is read up to behind its error code.
func (c *Client) onCoordinator(ctx context.Context, group string, operation opCode, w *writer, extra time.Duration) (*reader, error) {
	// The code is in the frame as well; older brokers have it here alone.
	read := func(payload []byte) (*reader, error) {
		r := newReader(payload)
		if code := ErrorCode(r.uint16()); code != 0 {
			return nil, &BrokerError{Code: code}
		}
		return r, r.err
	}
	coordinator := func(ctx context.Context) (string, error) {
		c.mu.Lock()
		known := c.coordinators[group]
		c.mu.Unlock()
		if known != "" {
			return known, nil
		}
		connection, err := c.any(ctx)
		if err != nil {
			return "", err
		}
		payload, err := connection.request(ctx, opFindCoordinator, newWriter().string(group).int8(0))
		if err != nil {
			return "", err
		}
		r, err := read(payload)
		if err != nil {
			return "", err
		}
		r.int32()
		host := r.string()
		known = net.JoinHostPort(host, strconv.Itoa(int(r.int32())))
		if r.err != nil {
			return "", r.err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.coordinators[group] = known
		return known, nil
	}
	forget := func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.coordinators, group)
	}
	return c.send(ctx, coordinator, forget, operation, w, read, true, extra)
}

func (c *Client) onAny(ctx context.Context, operation opCode, w *writer, repeatable bool) ([]byte, error) {
	anyone := func(context.Context) (string, error) { return "", nil }
	r, err := c.send(ctx, anyone, func() {}, operation, w, newReaderOf, repeatable, 0)
	if err != nil {
		return nil, err
	}
	return r.data, nil
}

// send finds the broker a request belongs to and sends it there, again and a little slower each time while the broker
// is another one by now or cannot be reached. A request that is not repeatable is sent again only where it was refused.
// The codes in behind are those of a broker that has not heard yet what another one said of it: the leader of a
// partition that was made a moment ago.
func (c *Client) send(
	ctx context.Context, find func(context.Context) (string, error), forget func(), operation opCode, w *writer,
	read func([]byte) (*reader, error), repeatable bool, extra time.Duration, behind ...ErrorCode,
) (*reader, error) {
	within := c.config.RequestTimeout + extra
	bounded, cancel := context.WithTimeout(ctx, within)
	defer cancel()
	var failure error
	for backoff := firstBackoff; ; backoff = min(backoff*2, longestBackoff) {
		sent := false
		r, err := func() (*reader, error) {
			address, err := find(bounded)
			if err != nil {
				return nil, err
			}
			connection, err := c.to(bounded, address)
			if err != nil {
				return nil, err
			}
			sent = true
			payload, err := connection.request(bounded, operation, w)
			if err != nil {
				return nil, err
			}
			return read(payload)
		}()
		switch {
		case err == nil:
			return r, nil
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case bounded.Err() != nil:
			if failure == nil || (sent && !repeatable) {
				return nil, fmt.Errorf("%w (%v)", ErrTimeout, within)
			}
			return nil, fmt.Errorf("%w (%v): %w", ErrTimeout, within, failure)
		case errors.Is(err, ErrConnectionLost):
			forget()
			if (sent && !repeatable) || c.isClosed() {
				return nil, err
			}
		default:
			// The leader of a partition, or the coordinator of a group, is another broker, or is not there yet.
			switch code := codeOf(err); {
			case code == NotLeader, code == NotCoordinator, code == CoordinatorNotAvailable, code == NotController,
				sent && slices.Contains(behind, code):
				forget()
			default:
				return nil, err
			}
		}
		failure = err
		select {
		case <-bounded.Done():
		case <-time.After(backoff):
		}
	}
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *Client) any(ctx context.Context) (*connection, error) {
	c.mu.Lock()
	for _, connection := range c.connections {
		if connection.usable() {
			c.mu.Unlock()
			return connection, nil
		}
	}
	addresses := append(slices.Collect(maps.Values(c.brokers)), c.bootstrap...)
	c.mu.Unlock()
	var failure error
	for _, address := range addresses {
		connection, err := c.to(ctx, address)
		if err == nil {
			return connection, nil
		}
		if failure = err; ctx.Err() != nil {
			break
		}
	}
	return nil, failure
}

// to connects to a broker, or to any where the address is empty.
func (c *Client) to(ctx context.Context, address string) (*connection, error) {
	if address == "" {
		return c.any(ctx)
	}
	c.mu.Lock()
	turn := c.connecting[address]
	if turn == nil {
		turn = make(chan struct{}, 1)
		c.connecting[address] = turn
	}
	c.mu.Unlock()
	select {
	case turn <- struct{}{}:
		defer func() { <-turn }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	c.mu.Lock()
	known, closed := c.connections[address], c.closed
	c.mu.Unlock()
	if closed {
		return nil, fmt.Errorf("the client is %w", ErrClosed)
	}
	if known != nil && known.usable() {
		return known, nil
	}
	opened, err := dial(ctx, address, c.config.TLS, c.config.ConnectTimeout)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		opened.close()
		return nil, fmt.Errorf("the client is %w", ErrClosed)
	}
	c.connections[address] = opened
	return opened, nil
}
