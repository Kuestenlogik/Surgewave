package surgewave

import (
	"context"
	"maps"
	"slices"
	"time"
)

// How often the leader looks whether the topics have other partitions than it has divided.
const looksForPartitions = 30 * time.Second

// membership is a consumer's place in its group. Everything but what stay does belongs to the consumer's caller.
type membership struct {
	client           *Client
	group            string
	topics           []string
	clientID         string
	sessionTimeout   time.Duration
	rebalanceTimeout time.Duration

	member     string
	generation int32
	divided    map[string]int // what this member has divided, where it leads the group
	stop       func()
	changed    chan struct{} // has something once the group has to be joined again
}

// member is what the leader is told about each of them.
type member struct {
	id     string
	topics []string
}

func isNoMember(err error) bool {
	code := codeOf(err)
	return code == UnknownMemberID || code == GroupNotFound
}

func isAnotherRound(err error) bool {
	code := codeOf(err)
	return code == RebalanceInProgress || code == IllegalGeneration
}

// join becomes a member, or joins the next round, and returns the partitions that fall to this member.
func (m *membership) join(ctx context.Context) ([]TopicPartition, error) {
	m.stopHeartbeats()
	for {
		assigned, err := m.joinOnce(ctx)
		switch {
		case err == nil:
			m.startHeartbeats()
			return assigned, nil
		case isNoMember(err) && m.member != "":
			m.member = ""
		case !isAnotherRound(err):
			return nil, err
		}
	}
}

func (m *membership) joinOnce(ctx context.Context) ([]TopicPartition, error) {
	subscription := writeSubscription(m.topics)
	w := newWriter().string(m.group)
	if m.member == "" {
		w.noString()
	} else {
		w.string(m.member)
	}
	w.noString().string(m.clientID).string("consumer")
	w.int32(int32(m.sessionTimeout.Milliseconds())).int32(int32(m.rebalanceTimeout.Milliseconds()))
	// The two names the .NET client offers too: members of one group need one in common.
	w.int16(2).string("range").blob(subscription).string("roundrobin").blob(subscription)
	r, err := m.client.onCoordinator(ctx, m.group, opJoinGroup, w, m.rebalanceTimeout)
	if err != nil {
		return nil, err
	}
	m.generation = r.int32()
	r.string() // the protocol; the leader divides, whichever it is
	leader := r.string()
	m.member = r.string()
	members := make([]member, r.count16(8))
	for i := range members {
		members[i].id = r.string()
		r.string() // its static id
		members[i].topics = readSubscription(r.blob())
	}
	if r.err != nil {
		return nil, r.err
	}

	m.divided = nil
	var shares map[string][]TopicPartition
	if leader == m.member {
		if m.divided, err = m.partitionCounts(ctx, members); err != nil {
			return nil, err
		}
		shares = divide(members, m.divided)
	}
	w = newWriter().string(m.group).string(m.member).int32(m.generation).count16(len(shares))
	for id, share := range shares {
		w.string(id).blob(writeAssignment(share))
	}
	if r, err = m.client.onCoordinator(ctx, m.group, opSyncGroup, w, m.rebalanceTimeout); err != nil {
		return nil, err
	}
	assignment := r.blob()
	if r.err != nil {
		return nil, r.err
	}
	return readAssignment(assignment)
}

func (m *membership) partitionCounts(ctx context.Context, members []member) (map[string]int, error) {
	counts := map[string]int{}
	for _, member := range members {
		for _, topic := range member.topics {
			counts[topic] = 0
		}
	}
	return m.countAgain(ctx, counts)
}

func (m *membership) countAgain(ctx context.Context, topics map[string]int) (map[string]int, error) {
	found, err := m.client.Metadata(ctx, slices.Sorted(maps.Keys(topics))...)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int, len(topics))
	for topic := range topics {
		counts[topic] = len(found.Topics[topic])
	}
	return counts, nil
}

func (m *membership) startHeartbeats() {
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	id, generation, divided := m.member, m.generation, m.divided
	go func() {
		defer close(stopped)
		if m.stay(ctx, id, generation, divided) {
			select {
			case m.changed <- struct{}{}:
			default:
			}
		}
	}()
	m.stop = func() {
		cancel()
		<-stopped
	}
}

func (m *membership) stopHeartbeats() {
	if m.stop != nil {
		m.stop()
		m.stop = nil
	}
	select { // what it said is about to be heeded
	case <-m.changed:
	default:
	}
}

// stay sends heartbeats and returns true when the group has to be joined again.
func (m *membership) stay(ctx context.Context, id string, generation int32, divided map[string]int) bool {
	ticks := time.NewTicker(m.sessionTimeout / 10)
	defer ticks.Stop()
	looksAt := time.Now().Add(looksForPartitions)
	for {
		select {
		case <-ctx.Done():
			return false
		case <-ticks.C:
		}
		w := newWriter().string(m.group).string(id).int32(generation)
		if _, err := m.client.onCoordinator(ctx, m.group, opHeartbeat, w, 0); err != nil {
			if isNoMember(err) || isAnotherRound(err) {
				return true
			}
			if m.client.isClosed() {
				return false
			}
			continue // it is tried again; a broker that has not heard of this member for too long says so
		}
		if len(divided) == 0 {
			continue
		}
		missing := slices.Contains(slices.Collect(maps.Values(divided)), 0)
		if missing || time.Now().After(looksAt) {
			looksAt = time.Now().Add(looksForPartitions)
			if counts, err := m.countAgain(ctx, divided); err == nil && !maps.Equal(counts, divided) {
				return true
			}
		}
	}
}

// leave tells the group, whose other members then get the partitions at once.
func (m *membership) leave(ctx context.Context) error {
	m.stopHeartbeats()
	if m.member == "" {
		return nil
	}
	_, err := m.client.onCoordinator(ctx, m.group, opLeaveGroup, newWriter().string(m.group).string(m.member), 0)
	m.member = ""
	if isNoMember(err) {
		return nil
	}
	return err
}

// divide deals the partitions of each topic out to the members that subscribe to it, one after the other.
func divide(members []member, partitions map[string]int) map[string][]TopicPartition {
	shares := make(map[string][]TopicPartition, len(members))
	divided := map[string]bool{}
	turn := 0
	for _, m := range members {
		shares[m.id] = append(shares[m.id], nil...)
		for _, topic := range m.topics {
			if divided[topic] {
				continue
			}
			divided[topic] = true
			for partition := range partitions[topic] {
				for !slices.Contains(members[turn%len(members)].topics, topic) {
					turn++
				}
				id := members[turn%len(members)].id
				shares[id] = append(shares[id], TopicPartition{topic, int32(partition)})
				turn++
			}
		}
	}
	return shares
}

// What the members of a group tell each other is in the format of Kafka's consumer protocol, version 0.

func bare() *writer { return &writer{} }

func writeSubscription(topics []string) []byte {
	w := bare().int16(0).count16(len(topics))
	for _, topic := range topics {
		w.string(topic)
	}
	return w.blob([]byte{}).buf
}

func readSubscription(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	r := newReader(data)
	r.uint16()
	topics := make([]string, r.count16(2))
	for i := range topics {
		topics[i] = r.string()
	}
	return topics
}

func writeAssignment(partitions []TopicPartition) []byte {
	byTopic := map[string][]int32{}
	for _, p := range partitions {
		byTopic[p.Topic] = append(byTopic[p.Topic], p.Partition)
	}
	w := bare().int16(0).count16(len(byTopic))
	for _, topic := range slices.Sorted(maps.Keys(byTopic)) {
		w.string(topic).int32(int32(len(byTopic[topic])))
		for _, partition := range byTopic[topic] {
			w.int32(partition)
		}
	}
	return w.blob([]byte{}).buf
}

func readAssignment(data []byte) ([]TopicPartition, error) {
	if len(data) == 0 {
		return nil, nil
	}
	r := newReader(data)
	r.uint16()
	var assigned []TopicPartition
	for range r.count16(6) {
		topic := r.string()
		for range r.count32(4) {
			assigned = append(assigned, TopicPartition{topic, r.int32()})
		}
	}
	return assigned, r.err
}
