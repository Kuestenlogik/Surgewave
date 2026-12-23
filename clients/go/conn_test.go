package surgewave

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fake is a broker that does what a running one does not do on demand.
type fake struct {
	address string
	port    int32
	seen    sync.Map // how often each operation was asked for, *atomic.Int32
}

func (f *fake) count(operation opCode) int32 {
	n, _ := f.seen.LoadOrStore(operation, &atomic.Int32{})
	return n.(*atomic.Int32).Load()
}

// answers a request with a frame, and hangs up on nil.
type answers func(f *fake, id uint32, operation opCode) []byte

func startFake(t *testing.T, answer answers) *fake {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	f := &fake{address: listener.Addr().String(), port: int32(listener.Addr().(*net.TCPAddr).Port)}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go f.serve(conn, answer)
		}
	}()
	return f
}

func (f *fake) serve(conn net.Conn, answer answers) {
	defer conn.Close()
	in := bufio.NewReader(conn)
	if _, err := io.ReadFull(in, make([]byte, 5)); err != nil {
		return
	}
	conn.Write(frameOf(0, opHandshake, 0, []byte{1, 0, 1, 0, 0}))
	header := make([]byte, requestHeaderSize)
	for {
		if _, err := io.ReadFull(in, header); err != nil {
			return
		}
		if _, err := io.CopyN(io.Discard, in, int64(binary.BigEndian.Uint32(header[8:]))); err != nil {
			return
		}
		operation := opCode(binary.BigEndian.Uint16(header[6:]))
		n, _ := f.seen.LoadOrStore(operation, &atomic.Int32{})
		n.(*atomic.Int32).Add(1)
		reply := answer(f, binary.BigEndian.Uint32(header[2:]), operation)
		if reply == nil {
			return
		}
		conn.Write(reply)
	}
}

func frameOf(id uint32, operation opCode, code ErrorCode, payload []byte) []byte {
	out := binary.BigEndian.AppendUint32([]byte{0, 0}, id)
	out = binary.BigEndian.AppendUint16(out, uint16(operation))
	out = binary.BigEndian.AppendUint16(out, uint16(code))
	return append(binary.BigEndian.AppendUint32(out, uint32(len(payload))), payload...)
}

func (f *fake) topicLedBy(id uint32, leader int32) []byte {
	w := bare().int16(1).int32(0).string("127.0.0.1").int32(f.port)
	w.int16(1).int16(0).string("t").int32(1).int16(0).int32(0).int32(leader)
	return frameOf(id, opGetMetadata, 0, w.buf)
}

func connect(t *testing.T, address string, config Config) *Client {
	t.Helper()
	client, err := Connect(t.Context(), address, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestARecordABrokerMayHaveIsNotSentAgain(t *testing.T) {
	broker := startFake(t, func(f *fake, id uint32, operation opCode) []byte {
		if operation == opGetMetadata {
			return f.topicLedBy(id, 0)
		}
		return nil
	})
	client := connect(t, broker.address, Config{})
	_, err := client.Produce(t.Context(), "t", 0, []RecordToSend{{Value: []byte("x")}}, AcksAll)
	if !errors.Is(err, ErrConnectionLost) || broker.count(opProduce) != 1 {
		t.Errorf("sent %d times, %v", broker.count(opProduce), err)
	}
}

func TestAReadGoesOnWithANewConnection(t *testing.T) {
	broker := startFake(t, func(f *fake, id uint32, operation opCode) []byte {
		switch {
		case operation == opGetMetadata:
			return f.topicLedBy(id, 0)
		case f.count(opFetch) == 1:
			return nil
		}
		return frameOf(id, operation, 0, bare().int64(5).int32(0).int64(5).buf)
	})
	fetched, err := connect(t, broker.address, Config{}).Fetch(t.Context(), "t", 0, 5, FetchOptions{})
	if err != nil || fetched.NextOffset != 5 || broker.count(opFetch) != 2 {
		t.Errorf("%v, %v", fetched, err)
	}
}

func TestAPartitionWithoutALeaderIsWaitedFor(t *testing.T) {
	broker := startFake(t, func(f *fake, id uint32, operation opCode) []byte {
		asked := f.count(opGetMetadata)
		switch {
		case operation == opGetMetadata && asked == 1:
			return f.topicLedBy(id, -1)
		case operation == opGetMetadata:
			return f.topicLedBy(id, 0)
		case asked == 2: // it has just stopped being the leader
			return frameOf(id, operation, NotLeader, nil)
		case asked == 3: // it is the leader, and has not heard of the topic yet
			return frameOf(id, operation, TopicNotFound, nil)
		}
		return frameOf(id, operation, 0, bare().int64(7).int32(1).buf)
	})
	offset, err := connect(t, broker.address, Config{}).Produce(t.Context(), "t", 0, []RecordToSend{{}}, AcksAll)
	if err != nil || offset != 7 || broker.count(opGetMetadata) != 4 {
		t.Errorf("%d, %v", offset, err)
	}
}

func TestAnErrorCarriesTheBrokersWords(t *testing.T) {
	broker := startFake(t, func(_ *fake, id uint32, _ opCode) []byte {
		return frameOf(id, opError, InvalidConfig, bare().string("no such thing").buf)
	})
	err := connect(t, broker.address, Config{}).CreateTopic(t.Context(), "t", TopicConfig{})
	if !errors.Is(err, &BrokerError{Code: InvalidConfig}) || err.Error() != "invalid config: no such thing" {
		t.Errorf("%v", err)
	}
}

func TestASilentBrokerIsNotWaitedForForEver(t *testing.T) {
	silence := make(chan struct{})
	defer close(silence)
	broker := startFake(t, func(*fake, uint32, opCode) []byte { <-silence; return nil })
	client := connect(t, broker.address, Config{RequestTimeout: 100 * time.Millisecond})
	if _, err := client.Metadata(t.Context()); !errors.Is(err, ErrTimeout) {
		t.Errorf("%v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if _, err := client.Metadata(ctx); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrTimeout) {
		t.Errorf("the caller's own deadline gave %v", err)
	}
}

func TestSomethingElseThatListensIsNoBroker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if conn, err := listener.Accept(); err == nil {
			io.WriteString(conn, "HTTP/1.1 400 Bad Request\r\n\r\n")
			conn.Close()
		}
	}()
	if _, err := Connect(t.Context(), listener.Addr().String(), Config{}); !errors.Is(err, ErrConnectionLost) {
		t.Errorf("%v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	if _, err := Connect(t.Context(), "127.0.0.1:"+strconv.Itoa(port), Config{}); !errors.Is(err, ErrConnectionLost) {
		t.Errorf("nobody listens: %v", err)
	}
}

// outOfTime is a context whose deadline has just passed, and whose timer has not run yet.
type outOfTime struct{ context.Context }

func (outOfTime) Deadline() (time.Time, bool) { return time.Now().Add(-time.Millisecond), true }

func TestARequestThatRunsOutOfTimeWhileItIsSentLeavesTheOthersAlone(t *testing.T) {
	arrived := make(chan struct{})
	broker := startFake(t, func(f *fake, id uint32, operation opCode) []byte {
		switch operation {
		case opJoinGroup:
			close(arrived)
			return []byte{} // it is held, as while the group waits for its other members
		case opSyncGroup:
			return append(frameOf(id-2, opJoinGroup, 0, []byte("joined")), frameOf(id, operation, 0, nil)...)
		}
		return frameOf(id, operation, 0, []byte("committed"))
	})
	connection, err := dial(t.Context(), broker.address, nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(connection.close)
	bounded, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	held := make(chan answer, 1)
	go func() {
		payload, err := connection.request(bounded, opJoinGroup, newWriter())
		held <- answer{payload, err}
	}()
	<-arrived
	if payload, err := connection.request(outOfTime{bounded}, opCommitOffset, newWriter()); err != nil || string(payload) != "committed" {
		t.Errorf("answered %q, %v", payload, err)
	}
	if _, err := connection.request(bounded, opSyncGroup, newWriter()); err != nil {
		t.Errorf("the connection is lost: %v", err)
	}
	if got := <-held; got.err != nil || string(got.payload) != "joined" {
		t.Errorf("the request that waited got %q, %v", got.payload, got.err)
	}
}
