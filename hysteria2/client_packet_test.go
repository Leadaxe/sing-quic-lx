package hysteria2

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
)

func receiveTestDatagram(sessionID uint32, packetID uint16, fragmentID, fragmentTotal byte, payload []byte) []byte {
	const destination = "127.0.0.1:53"
	data := make([]byte, 9+len(destination)+len(payload))
	binary.BigEndian.PutUint32(data, sessionID)
	binary.BigEndian.PutUint16(data[4:], packetID)
	data[6], data[7], data[8] = fragmentID, fragmentTotal, byte(len(destination))
	copy(data[9:], destination)
	copy(data[9+len(destination):], payload)
	return data
}

func receiveTestNumbered(sessionID uint32, sequence int, payload []byte) []byte {
	binary.BigEndian.PutUint32(payload, uint32(sequence))
	return receiveTestDatagram(sessionID, uint16(sequence), 0, 1, payload)
}

func receiveTestClient(sessionIDs ...uint32) (*Client, *clientQUICConnection) {
	ctx := context.Background()
	conn := &clientQUICConnection{udpConnMap: make(map[uint32]*udpPacketConn)}
	for _, id := range sessionIDs {
		conn.udpConnMap[id] = newUDPPacketConn(ctx, nil, nil)
	}
	return &Client{ctx: ctx}, conn
}

func receiveTestBurst(c *Client, conn *clientQUICConnection, datagrams [][]byte) error {
	return c.receiveMessages(conn, func(context.Context) ([]byte, error) {
		if len(datagrams) == 0 {
			return nil, io.EOF
		}
		data := datagrams[0]
		datagrams = datagrams[1:]
		return data, nil
	})
}

func requireReceiveTestBurst(t *testing.T, c *Client, conn *clientQUICConnection, datagrams [][]byte) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- receiveTestBurst(c, conn, datagrams)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("receive loop: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("receive loop blocked")
	}
}

func receiveTestRead(t *testing.T, conn *udpPacketConn, expected []byte) {
	t.Helper()
	if len(conn.data) == 0 {
		t.Fatal("no packet queued")
	}
	got := make([]byte, len(expected)+1)
	n, _, err := conn.ReadFrom(got)
	if err != nil || !bytes.Equal(got[:n], expected) {
		t.Fatalf("ReadFrom: got %x, %v; want %x", got[:n], err, expected)
	}
}

func receiveTestCheckSequence(t *testing.T, conn *udpPacketConn, count int) {
	t.Helper()
	if got := len(conn.data); got != count {
		t.Fatalf("got %d queued packets, want %d", got, count)
	}
	expected := make([]byte, 4)
	for seq := range count {
		binary.BigEndian.PutUint32(expected, uint32(seq))
		receiveTestRead(t, conn, expected)
	}
}

func TestClientReceiveDatagramOrder(t *testing.T) {
	t.Parallel()
	const sessionID = 1
	client, conn := receiveTestClient(sessionID)
	session := conn.udpConnMap[sessionID]
	datagrams := make([][]byte, cap(session.data))
	for seq := range datagrams {
		datagrams[seq] = receiveTestNumbered(sessionID, seq, make([]byte, 4))
	}
	for range 32 {
		requireReceiveTestBurst(t, client, conn, datagrams)
		receiveTestCheckSequence(t, session, len(datagrams))
	}
}

func TestClientReceiveInterleavedSessions(t *testing.T) {
	t.Parallel()
	const fragmentedID, ordinaryID = 1, 2
	client, conn := receiveTestClient(fragmentedID, ordinaryID)
	fragmented := conn.udpConnMap[fragmentedID]
	const count = 32
	last := bytes.Repeat([]byte{2}, 1024)
	datagrams := make([][]byte, 0, count*3)
	for seq := range count {
		first := bytes.Repeat([]byte{byte(seq)}, 1024)
		// Complete packets receive their last fragment first. Odd packet IDs
		// receive only one fragment and must not hold up either session.
		if seq%2 == 0 {
			datagrams = append(datagrams, receiveTestDatagram(fragmentedID, uint16(seq), 1, 2, last))
		}
		datagrams = append(datagrams,
			receiveTestNumbered(ordinaryID, seq, make([]byte, 4)),
			receiveTestDatagram(fragmentedID, uint16(seq), 0, 2, first),
		)
	}
	requireReceiveTestBurst(t, client, conn, datagrams)
	defer fragmented.defragger.packetMap.Clear()
	receiveTestCheckSequence(t, conn.udpConnMap[ordinaryID], count)
	if got := len(fragmented.data); got != count/2 {
		t.Fatalf("got %d reassembled packets, want %d", got, count/2)
	}
	for seq := 0; seq < count; seq += 2 {
		expected := append(bytes.Repeat([]byte{byte(seq)}, 1024), last...)
		receiveTestRead(t, fragmented, expected)
	}
}

func TestClientReceiveFullSessionQueue(t *testing.T) {
	t.Parallel()
	const fullID, otherID = 1, 2
	client, conn := receiveTestClient(fullID, otherID)
	full := conn.udpConnMap[fullID]
	other := conn.udpConnMap[otherID]
	datagrams := make([][]byte, 2*cap(full.data), 2*cap(full.data)+1)
	for seq := range datagrams {
		datagrams[seq] = receiveTestNumbered(fullID, seq, make([]byte, 4))
	}
	datagrams = append(datagrams, receiveTestNumbered(otherID, 0, make([]byte, 4)))
	requireReceiveTestBurst(t, client, conn, datagrams)
	// A reassembled packet owns a pooled payload, unlike single datagrams
	// that borrow the QUIC slice. Verify the full queue releases that payload.
	payload := buf.NewSize(16)
	payload.Extend(16)
	full.inputPacket(&udpMessage{fragmentTotal: 1, data: payload})
	if payload.Len() != 0 || payload.Cap() != 0 {
		t.Fatal("dropped packet retained its owned payload")
	}
	receiveTestCheckSequence(t, other, 1)
	receiveTestCheckSequence(t, full, cap(full.data))
	requireReceiveTestBurst(t, client, conn, datagrams[:1])
	receiveTestCheckSequence(t, full, 1)
}

func BenchmarkClientReceiveDatagrams(b *testing.B) {
	for _, config := range []struct {
		name       string
		concurrent bool
		capacity   int
	}{
		{"Goroutine64", true, 64},
		{"FIFO64", false, 64},
		{"FIFO256", false, 256},
	} {
		for _, burst := range []struct {
			name  string
			count int
		}{
			{"Burst32", 32},
			{"Burst128", 128},
		} {
			b.Run(config.name+"/"+burst.name, func(b *testing.B) {
				const sessionID, payloadSize = 1, 1024
				client, conn := receiveTestClient(sessionID)
				session := conn.udpConnMap[sessionID]
				session.data = make(chan *udpMessage, config.capacity)
				datagrams := make([][]byte, burst.count)
				payload := make([]byte, payloadSize)
				for seq := range datagrams {
					datagrams[seq] = receiveTestNumbered(sessionID, seq, payload)
				}
				var workers sync.WaitGroup
				var dropped, reordered int
				b.ReportAllocs()
				b.ResetTimer()
				for range b.N {
					if config.concurrent {
						// Match the old scheduling strategy and wait for every
						// handler before inspecting the queue or starting a burst.
						for _, datagram := range datagrams {
							workers.Add(1)
							go func() {
								defer workers.Done()
								if err := client.handleMessage(conn, datagram); err != nil {
									b.Error(err)
								}
							}()
						}
						workers.Wait()
					} else if err := receiveTestBurst(client, conn, datagrams); !errors.Is(err, io.EOF) {
						b.Fatal(err)
					}
					queued := len(session.data)
					dropped += burst.count - queued
					maxSequence := -1
					for range queued {
						packet := <-session.data
						seq := int(binary.BigEndian.Uint32(packet.data.Bytes()))
						if seq < maxSequence {
							reordered++
						}
						maxSequence = max(maxSequence, seq)
						packet.releaseMessage()
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(dropped)/float64(b.N), "drops/burst")
				b.ReportMetric(float64(reordered)/float64(b.N), "reordered/burst")
				b.ReportMetric(float64(b.N*burst.count-dropped)/b.Elapsed().Seconds(), "delivered-pkt/s")
			})
		}
	}
}
