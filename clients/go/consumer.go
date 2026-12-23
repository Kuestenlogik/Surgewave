package surgewave

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

const (
	// A broker carries out so many waiting requests of a connection at a time; one more would hold up what is behind it.
	waitingFetches = 32
	fetchWait      = 500 * time.Millisecond
	longestPause   = 5 * time.Second
)

// TopicPartition is a partition of a topic.
type TopicPartition struct {
	Topic     string
	Partition int32
}

// ConsumerConfig is what a consumer reads and how.
type ConsumerConfig struct {
	// Topics are the topics to read. [Consumer.Assign] names single partitions instead.
	Topics []string
	// Group is the consumer group to be a member of. Without one every partition of the topics is read.
	Group string
	// Start is where to begin a partition the group has not committed an offset for: Latest, the default, or Earliest.
	Start int64
	// CommitInterval is the time between two commits, 5 seconds by default. A negative one leaves committing to
	// [Consumer.Commit].
	CommitInterval time.Duration
	// ReadUncommitted hands out the records of transactions that are not committed too.
	ReadUncommitted bool
	// MaxFetchBytes is about how much is read ahead of a partition. The default is 1 MiB.
	MaxFetchBytes int32
	// SessionTimeout is after how long the group gives a silent member's partitions to others, 30 seconds by default.
	SessionTimeout time.Duration
	// RebalanceTimeout is how long the other members have to join again when the group changes, 60 seconds by default.
	// A caller that takes longer than this for the records of one Poll may lose its partitions meanwhile.
	RebalanceTimeout time.Duration
	// ClientID is what the group's description names this member by.
	ClientID string
}

// Consumer reads records from topics.
//
// With a group the partitions of the topics are divided among the group's members, and the group remembers how far it
// has read. Without one, every partition of the topics is read, from where Start says.
//
// The records of a [Consumer.Poll] count as processed when the next one is made. What is processed is committed every
// CommitInterval, when partitions go to another member, and by [Consumer.Close]. Records that were handed out last
// when the consumer ended are therefore read again unless [Consumer.Commit] was called: every record is processed at
// least once.
type Consumer struct {
	client  *Client
	config  ConsumerConfig
	group   *membership
	fetches chan struct{}
	news    chan struct{} // has something when there are records, or a failure
	closing context.Context
	close   context.CancelFunc

	calls     chan struct{} // held by the call that is under way
	joined    bool
	joining   chan joined // while the group is being joined
	handedOut map[TopicPartition]int64
	processed map[TopicPartition]int64
	commitsAt time.Time

	mu      sync.Mutex
	sources map[TopicPartition]*source
	order   []TopicPartition
	failure error
}

// joined is what came of joining the group.
type joined struct {
	positions map[TopicPartition]int64
	err       error
}

// source is a partition that is read ahead of the caller.
type source struct {
	records      []Record
	waitingBytes int
	taken        chan struct{}
	cancel       context.CancelFunc
	stopped      chan struct{}
}

// NewConsumer makes a consumer. It begins with the first [Consumer.Poll]; the client stays open when it is closed.
func NewConsumer(client *Client, config ConsumerConfig) (*Consumer, error) {
	config.Start = cmp.Or(config.Start, Latest)
	if config.Start != Latest && config.Start != Earliest {
		return nil, errors.New("a consumer starts at Latest or Earliest")
	}
	config.CommitInterval = cmp.Or(config.CommitInterval, 5*time.Second)
	config.MaxFetchBytes = cmp.Or(config.MaxFetchBytes, 1024*1024)
	config.SessionTimeout = cmp.Or(config.SessionTimeout, 30*time.Second)
	config.RebalanceTimeout = cmp.Or(config.RebalanceTimeout, 60*time.Second)
	config.ClientID = cmp.Or(config.ClientID, "surgewave-go")
	if config.SessionTimeout < 0 || config.RebalanceTimeout < 0 {
		return nil, errors.New("a timeout of a consumer is not negative")
	}
	config.Topics = slices.Clone(config.Topics)
	c := &Consumer{
		client: client, config: config, fetches: make(chan struct{}, waitingFetches), news: make(chan struct{}, 1),
		calls: make(chan struct{}, 1), handedOut: map[TopicPartition]int64{}, processed: map[TopicPartition]int64{},
		sources: map[TopicPartition]*source{},
	}
	c.closing, c.close = context.WithCancel(context.Background())
	if config.Group != "" && len(config.Topics) > 0 {
		c.group = &membership{
			client: client, group: config.Group, topics: config.Topics, clientID: config.ClientID,
			sessionTimeout: config.SessionTimeout, rebalanceTimeout: config.RebalanceTimeout,
			changed: make(chan struct{}, 1),
		}
	}
	return c, nil
}

// begin waits for the call that is under way and returns a context that ends with the consumer.
func (c *Consumer) begin(ctx context.Context) (context.Context, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	select {
	case c.calls <- struct{}{}:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	if c.closing.Err() != nil {
		<-c.calls
		return nil, nil, c.isClosed()
	}
	bounded, cancel := context.WithCancel(ctx)
	unlink := context.AfterFunc(c.closing, cancel)
	return bounded, func() {
		unlink()
		cancel()
		<-c.calls
	}, nil
}

func (c *Consumer) isClosed() error { return fmt.Errorf("the consumer is %w", ErrClosed) }

// Assignment returns the partitions this consumer reads at the moment.
func (c *Consumer) Assignment() []TopicPartition {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.order)
}

// Assign reads exactly these partitions, each from the given offset. Latest and Earliest are one end of the partition,
// unless the group has committed an offset for it, which then counts. It takes the place of Topics: the partitions are not divided among the members of a group.
func (c *Consumer) Assign(ctx context.Context, partitions map[TopicPartition]int64) error {
	if len(c.config.Topics) > 0 {
		return errors.New("a consumer reads topics or the partitions it is assigned, not both")
	}
	ctx, end, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	c.stopReading()
	if err := c.read(ctx, partitions); err != nil {
		return err
	}
	c.joined = true
	return nil
}

// Seek goes on reading a partition at another offset, or at Latest or Earliest.
func (c *Consumer) Seek(ctx context.Context, partition TopicPartition, offset int64) error {
	ctx, end, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	if !slices.Contains(c.Assignment(), partition) {
		return fmt.Errorf("%s-%d is not assigned to this consumer", partition.Topic, partition.Partition)
	}
	position, err := c.position(ctx, partition, offset)
	if err != nil {
		return err
	}
	c.stopReading(partition)
	delete(c.handedOut, partition)
	delete(c.processed, partition)
	c.start(partition, position)
	return nil
}

// Poll waits for records and returns those there are, at most max.
//
// Asking says that the records handed out before are processed. Where the group has changed, this joins it again first.
func (c *Consumer) Poll(ctx context.Context, max int) ([]Record, error) {
	caller := ctx
	ctx, end, err := c.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer end()
	maps.Copy(c.processed, c.handedOut)
	clear(c.handedOut)
	records, err := c.poll(ctx, max)
	if err != nil && caller.Err() == nil && c.closing.Err() != nil {
		return nil, c.isClosed()
	}
	return records, err
}

func (c *Consumer) poll(ctx context.Context, max int) ([]Record, error) {
	var changed chan struct{}
	if c.group != nil {
		changed = c.group.changed
	}
	for {
		if err := c.beAMember(ctx); err != nil {
			return nil, err
		}
		c.commitNowAndThen(ctx)
		if records, err := c.take(max); len(records) > 0 || err != nil {
			return records, err
		}
		var due <-chan time.Time
		if c.commitsItself() && len(c.processed) > 0 {
			due = time.After(time.Until(c.commitsAt))
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.news:
		case <-changed:
			c.joined = false
		case <-due:
		}
	}
}

// Commit commits everything handed out so far, the latest records included.
func (c *Consumer) Commit(ctx context.Context) error {
	ctx, end, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer end()
	maps.Copy(c.processed, c.handedOut)
	clear(c.handedOut)
	return c.commit(ctx)
}

// Close commits what is processed, leaves the group and stops reading. A Poll that waits returns ErrClosed.
func (c *Consumer) Close() error {
	c.close()
	c.calls <- struct{}{}
	defer func() { <-c.calls }()
	c.stopReading()
	if c.joining != nil {
		<-c.joining
	}
	var err error
	if c.commitsItself() {
		err = c.commit(context.Background())
	}
	if c.group != nil {
		err = errors.Join(err, c.group.leave(context.Background()))
	}
	return err
}

// Which partitions

func (c *Consumer) beAMember(ctx context.Context) error {
	if c.group != nil {
		select {
		case <-c.group.changed:
			c.joined = false
		default:
		}
	}
	if c.joined {
		return nil
	}
	partitions := map[TopicPartition]int64{}
	if c.group == nil {
		if len(c.config.Topics) == 0 {
			return errors.New("a consumer without topics needs partitions: call Assign first")
		}
		for _, topic := range c.config.Topics {
			count, err := c.client.Partitions(ctx, topic)
			if err != nil {
				return err
			}
			for partition := range count {
				partitions[TopicPartition{topic, partition}] = c.config.Start
			}
		}
	} else {
		// The records handed out are processed, since the caller asks for more: whoever gets the partition next goes
		// on behind them.
		if c.joining == nil {
			c.stopReading()
			if c.commitsItself() {
				if _ = c.commit(ctx); ctx.Err() != nil {
					return ctx.Err()
				}
			}
			clear(c.processed) // what is not committed by now is read again, maybe by somebody else
			// A poll that is given up in the middle of this does not end it: the group would wait for a member that
			// has joined and does not know it. The next poll goes on with it.
			joining := make(chan joined, 1)
			c.joining = joining
			go func() {
				assigned, err := c.group.join(c.closing)
				if err != nil {
					joining <- joined{err: err}
					return
				}
				for _, partition := range assigned {
					partitions[partition] = c.config.Start
				}
				positions, err := c.positions(c.closing, partitions)
				joining <- joined{positions, err}
			}()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case got := <-c.joining:
			c.joining = nil
			if got.err != nil {
				return got.err
			}
			c.startAll(got.positions)
			c.joined = true
			return nil
		}
	}
	if err := c.read(ctx, partitions); err != nil {
		return err
	}
	c.joined = true
	return nil
}

// read begins to read the partitions, all of them or none.
func (c *Consumer) read(ctx context.Context, partitions map[TopicPartition]int64) error {
	positions, err := c.positions(ctx, partitions)
	if err == nil {
		c.startAll(positions)
	}
	return err
}

func (c *Consumer) startAll(positions map[TopicPartition]int64) {
	for partition, position := range positions {
		c.start(partition, position)
	}
}

// positions finds where to begin each of the partitions.
func (c *Consumer) positions(ctx context.Context, partitions map[TopicPartition]int64) (map[TopicPartition]int64, error) {
	type result struct {
		partition TopicPartition
		position  int64
		err       error
	}
	results := make(chan result, len(partitions))
	turns := make(chan struct{}, waitingFetches)
	for partition, offset := range partitions {
		go func() {
			turns <- struct{}{}
			defer func() { <-turns }()
			if c.config.Group != "" && offset < 0 {
				committed, err := c.client.CommittedOffset(ctx, c.config.Group, partition.Topic, partition.Partition)
				if err != nil {
					results <- result{err: err}
					return
				}
				if committed >= 0 {
					offset = committed
				}
			}
			position, err := c.position(ctx, partition, offset)
			results <- result{partition, position, err}
		}()
	}
	positions := make(map[TopicPartition]int64, len(partitions))
	var failure error
	for range partitions {
		got := <-results
		if got.err != nil {
			failure = got.err
		}
		positions[got.partition] = got.position
	}
	return positions, failure
}

func (c *Consumer) position(ctx context.Context, partition TopicPartition, offset int64) (int64, error) {
	if offset >= 0 {
		return offset, nil
	}
	return c.client.OffsetFor(ctx, partition.Topic, partition.Partition, offset)
}

func (c *Consumer) start(partition TopicPartition, position int64) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &source{taken: make(chan struct{}, 1), cancel: cancel, stopped: make(chan struct{})}
	c.mu.Lock()
	c.sources[partition] = s
	c.order = append(c.order, partition)
	c.mu.Unlock()
	go func() {
		defer close(s.stopped)
		c.readAhead(ctx, partition, s, position)
	}()
}

// stopReading stops the named partitions, or all.
func (c *Consumer) stopReading(partitions ...TopicPartition) {
	c.mu.Lock()
	if len(partitions) == 0 {
		partitions = slices.Clone(c.order)
	}
	stopped := make([]*source, len(partitions))
	for i, partition := range partitions {
		stopped[i] = c.sources[partition]
		delete(c.sources, partition)
	}
	c.order = slices.DeleteFunc(c.order, func(p TopicPartition) bool { return slices.Contains(partitions, p) })
	c.mu.Unlock()
	for _, s := range stopped {
		s.cancel()
	}
	for _, s := range stopped {
		<-s.stopped
	}
}

// What they have

func (c *Consumer) readAhead(ctx context.Context, partition TopicPartition, s *source, position int64) {
	options := FetchOptions{MaxBytes: c.config.MaxFetchBytes, MaxWait: fetchWait, ReadUncommitted: c.config.ReadUncommitted}
	for pause := firstBackoff; ; {
		// The next records are there when these are used up; more than that would only take memory.
		for c.hasEnough(s) {
			select {
			case <-s.taken:
			case <-ctx.Done():
				return
			}
		}
		select {
		case c.fetches <- struct{}{}:
		case <-ctx.Done():
			return
		}
		fetched, err := c.client.Fetch(ctx, partition.Topic, partition.Partition, position, options)
		<-c.fetches
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			pause = firstBackoff
			position = fetched.NextOffset
			if len(fetched.Records) > 0 {
				c.mu.Lock()
				s.records = append(s.records, fetched.Records...)
				for i := range fetched.Records {
					s.waitingBytes += sizeOf(&fetched.Records[i])
				}
				c.mu.Unlock()
				c.tell()
			}
		case (errors.Is(err, ErrConnectionLost) || errors.Is(err, ErrTimeout)) && !c.client.isClosed():
			select {
			case <-time.After(pause):
				pause = min(pause*2, longestPause)
			case <-ctx.Done():
				return
			}
		default:
			c.mu.Lock()
			c.failure = err
			c.mu.Unlock()
			c.tell()
			return
		}
	}
}

func (c *Consumer) tell() {
	select {
	case c.news <- struct{}{}:
	default:
	}
}

func (c *Consumer) hasEnough(s *source) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return s.waitingBytes >= int(c.config.MaxFetchBytes)
}

func (c *Consumer) take(max int) ([]Record, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var taken []Record
	for range len(c.order) {
		if len(taken) >= max {
			break
		}
		// The next call begins with another partition, so that a busy one does not keep the others waiting.
		partition := c.order[0]
		c.order = append(c.order[1:], partition)
		s := c.sources[partition]
		n := min(len(s.records), max-len(taken))
		if n == 0 {
			continue
		}
		for i := range n {
			s.waitingBytes -= sizeOf(&s.records[i])
		}
		taken = append(taken, s.records[:n]...)
		s.records = s.records[n:]
		if len(s.records) == 0 {
			s.records = nil
		}
		c.handedOut[partition] = taken[len(taken)-1].Offset + 1
		select {
		case s.taken <- struct{}{}:
		default:
		}
	}
	if len(taken) > 0 {
		return taken, nil
	}
	err := c.failure
	c.failure = nil
	return nil, err
}

func sizeOf(record *Record) int { return 64 + len(record.Key) + len(record.Value) }

// How far

func (c *Consumer) commitsItself() bool { return c.config.CommitInterval > 0 }

func (c *Consumer) commitNowAndThen(ctx context.Context) {
	if !c.commitsItself() || len(c.processed) == 0 {
		return
	}
	now := time.Now()
	switch {
	case c.commitsAt.IsZero():
		c.commitsAt = now.Add(c.config.CommitInterval)
	case !now.Before(c.commitsAt):
		c.commitsAt = now.Add(c.config.CommitInterval)
		_ = c.commit(ctx) // what does not succeed is tried again
	}
}

func (c *Consumer) commit(ctx context.Context) error {
	if c.config.Group == "" {
		clear(c.processed)
		return nil
	}
	member, generation := "", int32(-1)
	if c.group != nil {
		member, generation = c.group.member, c.group.generation
	}
	for partition, offset := range c.processed {
		if err := c.client.commit(ctx, c.config.Group, member, generation, partition, offset); err != nil {
			return err
		}
		delete(c.processed, partition)
	}
	return nil
}
