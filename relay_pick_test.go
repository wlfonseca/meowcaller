package meowcaller

import "testing"

func TestGetMediaRelayEndpointPrefersPeerRelay(t *testing.T) {
	rd := &relayData{endpoints: []relayEndpoint{
		{relayName: "fra3c01", authTokenID: 1},
		{relayName: "lga3c03", authTokenID: 1},
		{relayName: "fna1", isFNA: true, authTokenID: 1},
		{relayName: "lis1c01", authTokenID: 0},
	}}
	if got := getMediaRelayEndpoint(rd, false); got.relayName != "fra3c01" {
		t.Fatalf("sem latência do destinatário: padrão, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162, "lga3c03": 105, "lis1c01": 82, "fna1": 1}
	if got := getMediaRelayEndpoint(rd, false); got.relayName != "lis1c01" {
		t.Fatalf("menor latência em comum (sem FNA): lis1c01, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162, "lga3c03": 105}
	if got := getMediaRelayEndpoint(rd, false); got.relayName != "lga3c03" {
		t.Fatalf("lga3c03, veio %s", got.relayName)
	}
	rd.peerLatency = map[string]uint32{"for2c01": 162}
	if got := getMediaRelayEndpoint(rd, false); got.relayName != "fra3c01" {
		t.Fatalf("sem relay em comum: padrão, veio %s", got.relayName)
	}
}

func TestGetMediaRelayEndpointInboundUsesCallerFNARelay(t *testing.T) {
	rd := &relayData{endpoints: []relayEndpoint{{relayName: "for2c01"}, {relayName: "fjdo10c02", isFNA: true, authTokenID: 1}}}
	if got := getMediaRelayEndpoint(rd, true); got.relayName != "fjdo10c02" {
		t.Fatalf("recebida: relay FNA de quem liga, veio %s", got.relayName)
	}
}
