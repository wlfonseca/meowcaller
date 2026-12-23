package signaling

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

func TestMediaTuningKeepsTheLossRecoveryKeys(t *testing.T) {
	raw, err := os.ReadFile("testdata/voip_settings_sample.json")
	if err != nil {
		t.Fatal(err)
	}
	got := MediaTuning(raw)
	t.Log(len(got), got)
	if !strings.Contains(strings.Join(got, " "), "rc.audio_nack_algo_mask=12") {
		t.Error("audio_nack_algo_mask was cut")
	}
	var many strings.Builder
	for i := range 200 {
		fmt.Fprintf(&many, `"jb_%d":"1",`, i)
	}
	big := MediaTuning([]byte(`{"a":{` + many.String() + `"x":"1"},"z":{"enable_hbh_nack_audio":"1"}}`))
	if len(big) != 80 || big[0] != "z.enable_hbh_nack_audio=1" {
		t.Errorf("%d entries, first %q", len(big), big[0])
	}
	for _, bad := range []string{"", "null", "[1]", `{"rc":7}`, `{"rc":{"dtx":{"a":[1]}}}`, "{"} {
		MediaTuning([]byte(bad))
	}
}
