package meowcaller

import (
	"testing"

	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
)

func TestGetMediaRelayEndpointPrefersPeerRelay(t *testing.T) {
	rd := &relayData{endpoints: []relayEndpoint{
		{relayName: "fra3c01", authTokenID: 1},
		{relayName: "lga3c03", authTokenID: 1},
		{relayName: "fna1", isFNA: true, authTokenID: 1},
		{relayName: "lis1c01", authTokenID: 0},
	}}
	if got := getMediaRelayEndpoint(rd); got.relayName != "fra3c01" {
		t.Fatalf("sem latência do destinatário: padrão, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162, "lga3c03": 105, "lis1c01": 82, "fna1": 1}
	if got := getMediaRelayEndpoint(rd); got.relayName != "lis1c01" {
		t.Fatalf("menor latência em comum (sem FNA): lis1c01, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162, "lga3c03": 105}
	if got := getMediaRelayEndpoint(rd); got.relayName != "lga3c03" {
		t.Fatalf("lga3c03, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162}
	if got := getMediaRelayEndpoint(rd); got.relayName != "fra3c01" {
		t.Fatalf("sem relay em comum: padrão, veio %s", got.relayName)
	}
}

func TestParseRelayDataUsesXTokenID(t *testing.T) {
	ep := func(attrs waBinary.Attrs) waBinary.Node {
		return waBinary.Node{Tag: "te2", Attrs: attrs, Content: []byte{57, 144, 249, 57, 13, 150}}
	}
	node := &waBinary.Node{Tag: "relay", Content: []waBinary.Node{
		{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: make([]byte, 192)},
		{Tag: "token", Attrs: waBinary.Attrs{"id": "1"}, Content: make([]byte, 192)},
		{Tag: "token", Attrs: waBinary.Attrs{"id": "2"}, Content: make([]byte, 237)},
		ep(waBinary.Attrs{"relay_name": "lis1c01", "relay_id": "0", "token_id": "1", "auth_token_id": "0"}),
		ep(waBinary.Attrs{"relay_name": "fra3c01", "relay_id": "1", "xtoken_id": "2", "auth_token_id": "1"}),
	}}
	rd := parseRelayData(node)
	got := getMediaRelayEndpoint(rd)
	if got.relayName != "fra3c01" || got.tokenID != 2 || len(rd.relayTokens[got.tokenID]) != 237 {
		t.Fatalf("fra3c01 com xtoken_id=2 (237 bytes), veio %s token %d", got.relayName, got.tokenID)
	}
	if rd.endpoints[0].tokenID != 1 {
		t.Fatalf("token_id presente continua valendo, veio %d", rd.endpoints[0].tokenID)
	}
}

func TestGetMediaRelayEndpointInboundUsesCallerFNARelay(t *testing.T) {
	rd := &relayData{endpoints: []relayEndpoint{
		{relayName: "for2c01"}, {relayName: "fjdo10c02", isFNA: true, authTokenID: 1}, {relayName: "gig4c02"},
	}}
	if got := getMediaRelayEndpoint(rd); got.relayName != "for2c01" {
		t.Fatalf("chamada feita não muda: for2c01, veio %s", got.relayName)
	}
	rd.inbound = true
	if got := getMediaRelayEndpoint(rd); got.relayName != "fjdo10c02" {
		t.Fatalf("recebida: relay FNA de quem liga, veio %s", got.relayName)
	}
	rd.endpoints = rd.endpoints[:1]
	if got := getMediaRelayEndpoint(rd); got.relayName != "for2c01" {
		t.Fatalf("recebida sem FNA: regra padrão, veio %s", got.relayName)
	}
}

func TestErrorAckOnlyOnOfferEndsCall(t *testing.T) {
	for typ, ends := range map[string]bool{"accept": false, "offer": true, "": true} {
		c := &Client{log: zerolog.Nop()}
		e := newEngine(c)
		call := &Call{eng: e, id: "CID", phase: CallPhaseConnecting}
		e.entry("CID").call = call
		attrs := waBinary.Attrs{"class": "call", "error": "500"}
		if typ != "" {
			attrs["type"] = typ
		}
		e.onCallAck(&waBinary.Node{Tag: "ack", Attrs: attrs, Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"call-id": "CID"}}}})
		if got := call.State() == CallPhaseEnded; got != ends {
			t.Fatalf("type=%q: encerrou=%v, esperado %v", typ, got, ends)
		}
	}
}
