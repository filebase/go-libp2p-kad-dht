package net

import (
	"context"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"

	bhost "github.com/libp2p/go-libp2p/p2p/host/basic"
	swarmt "github.com/libp2p/go-libp2p/p2p/net/swarm/testing"

	pb "github.com/libp2p/go-libp2p-kad-dht/pb"

	"github.com/stretchr/testify/require"
)

func TestInvalidMessageSenderTracking(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	foo := peer.ID("asdasd")

	h, err := bhost.NewHost(swarmt.GenSwarm(t, swarmt.OptDisableReuseport), new(bhost.HostOpts))
	require.NoError(t, err)
	h.Start()
	defer h.Close()

	msgSender := NewMessageSenderImpl(h, []protocol.ID{"/test/kad/1.0.0"}).(*messageSenderImpl)

	_, err = msgSender.messageSenderForPeer(ctx, foo)
	require.Error(t, err, "should have failed to find message sender")

	msgSender.smlk.Lock()
	mscnt := len(msgSender.strmap)
	msgSender.smlk.Unlock()

	if mscnt > 0 {
		t.Fatal("should have no message senders in map")
	}
}

// A peer that accepts our stream but never reads from it must not block a send
// past its context deadline.
func TestSendMessageStalledPeer(t *testing.T) {
	const proto = protocol.ID("/test/kad/1.0.0")

	for name, opt := range map[string]swarmt.Option{
		"tcp":  swarmt.OptDisableQUIC,
		"quic": swarmt.OptDisableTCP,
	} {
		t.Run(name, func(t *testing.T) {
			newHost := func() *bhost.BasicHost {
				h, err := bhost.NewHost(swarmt.GenSwarm(t, opt, swarmt.OptDisableReuseport), new(bhost.HostOpts))
				require.NoError(t, err)
				h.Start()
				t.Cleanup(func() { h.Close() })
				return h
			}
			sender, stalled := newHost(), newHost()

			release := make(chan struct{})
			defer close(release)
			stalled.SetStreamHandler(proto, func(network.Stream) { <-release })
			require.NoError(t, sender.Connect(context.Background(), peer.AddrInfo{ID: stalled.ID(), Addrs: stalled.Addrs()}))

			msgSender := NewMessageSenderImpl(sender, []protocol.ID{proto})
			msg := pb.NewMessage(pb.Message_ADD_PROVIDER, make([]byte, 64<<10), 0)

			// Sends succeed until the stream's flow control window is full.
			for range 1000 {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- msgSender.SendMessage(ctx, stalled.ID(), msg) }()

				select {
				case err := <-done:
					if err != nil {
						return
					}
				case <-time.After(10 * time.Second):
					t.Fatal("send still blocked long after its deadline")
				}
			}
			t.Fatal("sends to a peer that never reads kept succeeding")
		})
	}
}
