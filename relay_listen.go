package meowcaller

import (
	"context"
	"crypto/rand"
	"sync/atomic"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/stun"
)

type relayPacket struct {
	data []byte
	err  error
}

// Reconexão de um relay que caiu ou parou de responder, como no WhatsApp Web
// (WAWebVoipSctpConnectionManagerConstants.SAME_PATH_RECONNECT_BACKOFF_MS). O relay
// responde ao ping a cada segundo, então silêncio total é conexão morta.
var (
	relayRedialBackoff = []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}
	relayRxTimeout     = 10 * time.Second
)

type redialFunc func() (relayChannel, error)

func redialRelay(ctx context.Context, redial redialFunc) (relayChannel, error) {
	var err error
	for _, wait := range relayRedialBackoff {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		var ch relayChannel
		if ch, err = redial(); err == nil {
			return ch, nil
		}
	}
	return nil, err
}

// meteredRelay mede o ping de cada relay e fecha o canal que ficou sem receber nada.
type meteredRelay struct {
	relayChannel
	pingAt atomic.Int64
	idle   *time.Timer
	onRTT  func(ms uint32)
}

func newMeteredRelay(ch relayChannel, onRTT func(ms uint32)) *meteredRelay {
	return &meteredRelay{relayChannel: ch, onRTT: onRTT, idle: time.AfterFunc(relayRxTimeout, func() { _ = ch.Close() })}
}

func (m *meteredRelay) Send(p []byte) (int, error) {
	if mt, ok := stun.StunMessageType(p); ok && mt == msgWhatsappPing {
		m.pingAt.Store(time.Now().UnixNano())
	}
	return m.relayChannel.Send(p)
}

func (m *meteredRelay) Recv(buf []byte) (int, error) {
	n, err := m.relayChannel.Recv(buf)
	if err != nil {
		return n, err
	}
	m.idle.Reset(relayRxTimeout)
	if mt, ok := stun.StunMessageType(buf[:n]); ok && mt == msgWhatsappPong {
		if at := m.pingAt.Swap(0); at != 0 {
			m.onRTT(uint32(max(1, time.Since(time.Unix(0, at)).Milliseconds())))
		}
	}
	return n, nil
}

func (m *meteredRelay) Close() error {
	m.idle.Stop()
	return m.relayChannel.Close()
}

const (
	msgWhatsappPing = 0x0801
	msgWhatsappPong = 0x0802
)

func (e *engine) meterRelay(callID string, ep *relayEndpoint, ch relayChannel) relayChannel {
	return newMeteredRelay(ch, func(ms uint32) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if m := e.calls[callID]; m != nil {
			if m.relayRTT == nil {
				m.relayRTT = map[string]uint32{}
			}
			if old, ok := m.relayRTT[ep.relayName]; !ok || ms < old {
				m.relayRTT[ep.relayName] = ms
			}
		}
	})
}

// ownRelayRTT espera um pouco pela nossa medida do relay; sem ela vale fallback.
func (e *engine) ownRelayRTT(callID, relayName string, wait time.Duration, fallback uint32) uint32 {
	for deadline := time.Now().Add(wait); ; time.Sleep(50 * time.Millisecond) {
		e.mu.Lock()
		m := e.calls[callID]
		var ms uint32
		if m != nil {
			ms = m.relayRTT[relayName]
		}
		e.mu.Unlock()
		if ms != 0 {
			return ms
		}
		if m == nil || time.Now().After(deadline) {
			return fallback
		}
	}
}

// fanIn faz Recv juntar o que chega do canal principal e dos relays de escuta. O principal
// que cai é refeito; a leitura só acaba quando isso falha ou a chamada termina.
func (l *relayLink) fanIn(ctx context.Context, redial redialFunc) {
	l.inbox, l.done = make(chan relayPacket, 256), ctx.Done()
	go func() {
		buf := make([]byte, 1500)
		for {
			n, err := l.recvCurrent(buf)
			if err != nil {
				if l.isClosed() || ctx.Err() != nil {
					return
				}
				ch, redialErr := redialRelay(ctx, redial)
				if redialErr == nil {
					if l.swap(ch, l.Endpoint()) == nil {
						continue
					}
					_ = ch.Close()
				}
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
	open := func() (relayChannel, error) {
		c, allocate, err := e.connectAndAllocate(ctx, rd, ep, streamSsrcs, true)
		if err != nil {
			return nil, err
		}
		ch := e.meterRelay(callID, ep, c)
		go keepListenRelay(ctx, ch, allocate)
		return ch, nil
	}
	ch, err := open()
	for {
		if err == nil {
			pumpListenRelay(ctx, link, ch, state, func() { log.Info().Msg("peer media arriving on a listen relay") })
			_ = ch.Close()
		}
		if ctx.Err() != nil {
			return
		}
		log.Warn().AnErr("open_error", err).Msg("listen relay down, reconnecting")
		if ch, err = redialRelay(ctx, open); err != nil {
			log.Warn().Err(err).Msg("listen relay unavailable")
			return
		}
	}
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
