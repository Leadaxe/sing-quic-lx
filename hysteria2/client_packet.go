package hysteria2

import (
	"context"

	E "github.com/sagernet/sing/common/exceptions"
)

func (c *Client) loopMessages(conn *clientQUICConnection) {
	conn.closeWithError(c.receiveMessages(conn, conn.quicConn.ReceiveDatagram))
}

func (c *Client) receiveMessages(conn *clientQUICConnection, receive func(context.Context) ([]byte, error)) error {
	for {
		message, err := receive(c.ctx)
		if err != nil {
			return E.Cause(err, "receive message")
		}
		// Reassemble and enqueue in QUIC receive order. Full session queues drop
		// packets without waiting for the application.
		if err := c.handleMessage(conn, message); err != nil {
			return E.Cause(err, "handle message")
		}
	}
}

func (c *Client) handleMessage(conn *clientQUICConnection, data []byte) error {
	message := allocMessage()
	err := decodeUDPMessage(message, data)
	if err != nil {
		message.releaseMessage()
		return E.Cause(err, "decode UDP message")
	}
	conn.handleUDPMessage(message)
	return nil
}

func (c *clientQUICConnection) handleUDPMessage(message *udpMessage) {
	c.access.RLock()
	udpConn, loaded := c.udpConnMap[message.sessionID]
	c.access.RUnlock()
	if !loaded {
		message.releaseMessage()
		return
	}
	select {
	case <-udpConn.ctx.Done():
		message.releaseMessage()
		return
	default:
	}
	udpConn.inputPacket(message)
}
