package tuic

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
)

func receiveTestNumbered(sessionID uint16, sequence int) []byte {
	payload := buf.NewSize(4)
	binary.BigEndian.PutUint32(payload.Extend(4), uint32(sequence))
	message := &udpMessage{
		sessionID:     sessionID,
		packetID:      uint16(sequence),
		fragmentTotal: 1,
		destination:   M.ParseSocksaddr("127.0.0.1:53"),
		data:          payload,
	}
	packed := message.pack()
	defer packed.Release()
	payload.Release()
	return append([]byte(nil), packed.Bytes()...)
}

func requireReceiveTestBurst(t *testing.T, c *Client, conn *clientQUICConnection, datagrams [][]byte) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- c.receiveMessages(conn, func(context.Context) ([]byte, error) {
			if len(datagrams) == 0 {
				return nil, io.EOF
			}
			data := datagrams[0]
			datagrams = datagrams[1:]
			return data, nil
		})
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

func receiveTestCheckSequence(t *testing.T, conn *udpPacketConn, count int) {
	t.Helper()
	if got := len(conn.data); got != count {
		t.Fatalf("got %d queued packets, want %d", got, count)
	}
	packet := make([]byte, 8)
	for seq := range count {
		n, _, err := conn.ReadFrom(packet)
		if err != nil || n != 4 || binary.BigEndian.Uint32(packet) != uint32(seq) {
			t.Fatalf("packet %d: got %x, %v", seq, packet[:n], err)
		}
	}
}

func TestClientReceiveDatagramOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const fullID, otherID = 1, 2
	conn := &clientQUICConnection{udpConnMap: map[uint16]*udpPacketConn{
		fullID:  newUDPPacketConn(ctx, nil, false, false, nil),
		otherID: newUDPPacketConn(ctx, nil, false, false, nil),
	}}
	client := &Client{ctx: ctx}
	full := conn.udpConnMap[fullID]
	for range 32 {
		datagrams := make([][]byte, cap(full.data))
		for seq := range datagrams {
			datagrams[seq] = receiveTestNumbered(fullID, seq)
		}
		requireReceiveTestBurst(t, client, conn, datagrams)
		receiveTestCheckSequence(t, full, len(datagrams))
	}
	// A full session queue drops the excess and does not hold up another session.
	datagrams := make([][]byte, 0, 2*cap(full.data)+1)
	for seq := range 2 * cap(full.data) {
		datagrams = append(datagrams, receiveTestNumbered(fullID, seq))
	}
	datagrams = append(datagrams, receiveTestNumbered(otherID, 0))
	requireReceiveTestBurst(t, client, conn, datagrams)
	receiveTestCheckSequence(t, conn.udpConnMap[otherID], 1)
	receiveTestCheckSequence(t, full, cap(full.data))
}
