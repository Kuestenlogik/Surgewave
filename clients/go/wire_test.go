package surgewave

import (
	"bytes"
	"encoding/binary"
	"errors"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestTheHashOfAKeyIsKafkas(t *testing.T) {
	// From UtilsTest of Apache Kafka.
	for key, expected := range map[string]int32{
		"21": -973932308, "foobar": -790332482, "a-little-bit-long-string": -985981536,
		"a-little-bit-longer-string": -1486304829, "abc": 479470107,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
	} {
		if got := int32(murmur2([]byte(key))); got != expected {
			t.Errorf("murmur2(%q) = %d, not %d", key, got, expected)
		}
		if got := partitionOf([]byte(key), 7); got != (expected&0x7fffffff)%7 {
			t.Errorf("partitionOf(%q) = %d", key, got)
		}
	}
}

func TestBlobsAndHeadersTellNilFromEmpty(t *testing.T) {
	headers := map[string][]byte{"a": nil, "b": {}, "c": []byte("1")}
	w := bare().noString().string("příliš").blob(nil).blob([]byte{}).headers(headers)
	r := newReader(w.buf)
	if got := []string{r.string(), r.string()}; !slices.Equal(got, []string{"", "příliš"}) {
		t.Errorf("read %q", got)
	}
	if none, empty := r.blob(), r.blob(); none != nil || empty == nil || len(empty) != 0 {
		t.Errorf("read %v and %v", none, empty)
	}
	if got := r.headers(); !reflect.DeepEqual(got, headers) || r.err != nil || r.remaining() != 0 {
		t.Errorf("read %v, %v", got, r.err)
	}
}

func TestWhatDoesNotFitIsRefused(t *testing.T) {
	if w := bare().string(strings.Repeat("x", 0x8000)); w.err == nil {
		t.Error("a string that is too long was written")
	}
	if r := newReader([]byte{0, 5, 'a', 'b'}); r.string() != "" || !errors.Is(r.err, ErrProtocol) {
		t.Errorf("a string that ends early gave %v", r.err)
	}
	if r := newReader([]byte{0x7f, 0xff, 0xff, 0xff}); r.count32(8) != 0 || !errors.Is(r.err, ErrProtocol) {
		t.Errorf("a count beyond the payload gave %v", r.err)
	}
}

type sequence struct {
	literals         []byte
	distance, length int
}

// lz4Block writes a block; a length of 0 is the last sequence.
func lz4Block(sequences ...sequence) []byte {
	var out []byte
	rest := func(n int) {
		if n >= 15 {
			for n -= 15; n >= 255; n -= 255 {
				out = append(out, 255)
			}
			out = append(out, byte(n))
		}
	}
	for _, s := range sequences {
		match := max(s.length-4, 0)
		out = append(out, byte(min(len(s.literals), 15)<<4|min(match, 15)))
		rest(len(s.literals))
		out = append(out, s.literals...)
		if s.length > 0 {
			out = binary.LittleEndian.AppendUint16(out, uint16(s.distance))
			rest(match)
		}
	}
	return out
}

func TestAnLZ4BlockIsDecompressed(t *testing.T) {
	long := make([]byte, 512)
	for i := range long {
		long[i] = byte(i)
	}
	for _, test := range []struct {
		block    []byte
		expected string
	}{
		{lz4Block(sequence{[]byte("hello"), 0, 0}), "hello"},
		{lz4Block(sequence{[]byte("ab"), 2, 10}, sequence{[]byte("end"), 0, 0}), strings.Repeat("ab", 6) + "end"},
		{lz4Block(sequence{[]byte("x"), 1, 1000}, sequence{[]byte("yz"), 0, 0}), strings.Repeat("x", 1001) + "yz"},
		{lz4Block(sequence{long, 512, 300}, sequence{[]byte("!"), 0, 0}), string(long) + string(long[:300]) + "!"},
		{lz4Block(sequence{[]byte("abcdefgh"), 8, 4}, sequence{nil, 3, 7}, sequence{}), "abcdefghabcdbcdbcdb"},
	} {
		payload := append(binary.BigEndian.AppendUint32(nil, uint32(len(test.expected))), test.block...)
		if got, err := decompress(payload); err != nil || string(got) != test.expected {
			t.Errorf("%q gave %q, %v", test.block, got, err)
		}
	}
}

func TestADamagedLZ4BlockIsAnError(t *testing.T) {
	for _, block := range [][]byte{
		{}, []byte("\x50he"), []byte("\x10a\x00\x00"), []byte("\x10a\x05\x00"), []byte("\x10a\x01"), {0xf0},
		lz4Block(sequence{[]byte("x"), 1, 1000}, sequence{[]byte("yz"), 0, 0}),
	} {
		if _, err := decompressBlock(block, 5); !errors.Is(err, ErrProtocol) {
			t.Errorf("%q gave %v", block, err)
		}
	}
	for _, size := range []int32{-1, maxPayload + 1, maxPayload} {
		if _, err := decompress(append(binary.BigEndian.AppendUint32(nil, uint32(size)), 0)); !errors.Is(err, ErrProtocol) {
			t.Errorf("a size of %d gave %v", size, err)
		}
	}
}

func FuzzDecompress(f *testing.F) {
	f.Add(lz4Block(sequence{[]byte("ab"), 2, 10}, sequence{[]byte("end"), 0, 0}), 15)
	chance := rand.New(rand.NewPCG(4, 4))
	for range 500 {
		block := make([]byte, chance.IntN(40))
		for i := range block {
			block[i] = byte(chance.Uint32())
		}
		f.Add(block, 64)
	}
	f.Fuzz(func(t *testing.T, block []byte, size int) {
		if size < 0 || size > 1<<20 {
			return
		}
		if out, err := decompressBlock(block, size); err == nil && len(out) != size {
			t.Errorf("%d bytes, not %d", len(out), size)
		}
	})
}

func TestSubscriptionsAndAssignmentsComeBack(t *testing.T) {
	if got := readSubscription(writeSubscription([]string{"b", "a"})); !slices.Equal(got, []string{"b", "a"}) {
		t.Errorf("read %v", got)
	}
	got, err := readAssignment(writeAssignment([]TopicPartition{{"a", 0}, {"b", 1}, {"a", 2}}))
	if err != nil || !slices.Equal(got, []TopicPartition{{"a", 0}, {"a", 2}, {"b", 1}}) {
		t.Errorf("read %v, %v", got, err)
	}
	for _, nothing := range [][]byte{nil, writeAssignment(nil)} {
		if got, err := readAssignment(nothing); err != nil || len(got) != 0 {
			t.Errorf("read %v, %v", got, err)
		}
	}
	// What the Python client writes for the same, so that members of both can be in one group.
	if got := writeAssignment([]TopicPartition{{"a", 1}}); !bytes.Equal(got, []byte("\x00\x00\x00\x01\x00\x01a\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x00")) {
		t.Errorf("wrote %q", got)
	}
}

func TestPartitionsGoToThoseWhoSubscribeInEqualShares(t *testing.T) {
	shares := divide([]member{{"m1", []string{"a"}}, {"m2", []string{"a"}}, {"m3", []string{"a"}}}, map[string]int{"a": 7})
	var sizes []int
	for _, share := range shares {
		sizes = append(sizes, len(share))
	}
	if slices.Sort(sizes); !slices.Equal(sizes, []int{2, 2, 3}) {
		t.Errorf("divided as %v", shares)
	}

	shares = divide([]member{{"m1", []string{"a", "b"}}, {"m2", []string{"a"}}, {"m3", []string{"b"}}, {"m4", nil}}, map[string]int{"a": 3, "b": 3})
	all := map[TopicPartition]bool{}
	for id, share := range shares {
		for _, p := range share {
			all[p] = true
			if (id == "m2" && p.Topic != "a") || (id == "m3" && p.Topic != "b") || id == "m4" {
				t.Errorf("%s got %v", id, p)
			}
		}
	}
	if len(all) != 6 || len(slices.Collect(maps.Keys(shares))) != 4 {
		t.Errorf("divided as %v", shares)
	}
}

func TestABrokerIsNamedWithOrWithoutItsPort(t *testing.T) {
	for server, expected := range map[string]string{
		"broker": "broker:9092", "broker:1": "broker:1", "[::1]": "[::1]:9092", "[::1]:7": "[::1]:7",
	} {
		if got := withPort(server); got != expected {
			t.Errorf("%s is %s", server, got)
		}
	}
}
