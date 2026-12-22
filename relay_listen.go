package meowcaller

import (
	"context"
	"crypto/rand"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/stun"
)

type relayPacket struct {
	data []byte
	err  error
}

// fanIn faz Recv juntar o que chega do canal principal e dos relays de escuta.
// Só o fim do principal encerra a leitura.
func (l *relayLink) fanIn(ctx context.Context) {
	l.inbox, l.done = make(chan relayPacket, 256), ctx.Done()
	go func() {
		buf := make([]byte, 1500)
		for {
			n, err := l.recvCurrent(buf)
			if err != nil {
				select {
				case l.inbox <- relayPacket{err: err}:
				case <-ctx.Done():
				}
				return
			}
			if !l.deliver(ctx, buf[:n]) {
				return
			}
		}
	}()
}

func (l *relayLink) deliver(ctx context.Context, packet []byte) bool {
	select {
	case l.inbox <- relayPacket{data: append([]byte(nil), packet...)}:
		return true
	case <-ctx.Done():
		return false
	}
}

// listenRelay aloca em outro relay da oferta e entrega a voz que chegar por ele.
// Quem liga manda por um relay só, à escolha dele; o WhatsApp Web também mantém uma
// conexão por relay (WAWebVoipSctpConnectionState.sctpConnections). A nossa voz segue
// só pelo principal. Pacote repetido cai no lateAudioFilter.
func (e *engine) listenRelay(ctx context.Context, callID string, link *relayLink, rd *relayData, ep *relayEndpoint, streamSsrcs [9]uint32, state *groupRelayAllocateState) {
	log := e.c.log.With().Str("call_id", callID).Str("relay_name", ep.relayName).Logger()
	ch, allocate, err := e.connectAndAllocate(ctx, rd, ep, streamSsrcs, true)
	if err != nil {
		log.Warn().Err(err).Msg("listen relay unavailable")
		return
	}
	go keepListenRelay(ctx, ch, allocate)
	pumpListenRelay(ctx, link, ch, state, func() { log.Info().Msg("peer media arriving on a listen relay") })
}

// keepListenRelay repete allocate e ping a cada segundo e fecha o canal no fim da chamada.
func keepListenRelay(ctx context.Context, ch relayChannel, allocate []byte) {
	defer ch.Close()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		var tx [12]byte
		_, _ = rand.Read(tx[:])
		ping := stun.BuildWhatsappPing(tx)
		if _, err := ch.Send(ping[:]); err != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if _, err := ch.Send(allocate); err != nil {
			return
		}
	}
}

func pumpListenRelay(ctx context.Context, link *relayLink, ch relayChannel, state *groupRelayAllocateState, onMedia func()) {
	buf := make([]byte, 1500)
	heard := false
	for {
		n, err := ch.Recv(buf)
		if err != nil {
			return
		}
		switch relay.ClassifyRelayPacket(buf[:n]) {
		case relay.RelayPacketStun:
			if mt, ok := stun.StunMessageType(buf[:n]); ok && mt == stun.MsgBindingRequest {
				_, _, _ = state.SendBindingSuccess(buf[:n], func(p []byte) error {
					_, err := ch.Send(p)
					return err
				})
			}
		case relay.RelayPacketRtp, relay.RelayPacketRtcp:
			if !heard {
				heard = true
				onMedia()
			}
			if !link.deliver(ctx, buf[:n]) {
				return
			}
		}
	}
}
