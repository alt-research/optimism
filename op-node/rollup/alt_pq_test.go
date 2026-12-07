package rollup

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAltPQScheduleJSON(t *testing.T) {
	for _, data := range []string{`{}`, `{"alt_pq_time":0}`, `{"alt_pq_time":100}`} {
		var input, restored Config
		require.NoError(t, json.Unmarshal([]byte(data), &input))
		body, err := json.Marshal(&input)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(body, &restored))
		require.Equal(t, input.AltPQTime, restored.AltPQTime)
		if data == "{}" {
			require.Nil(t, restored.AltPQTime)
			require.NotContains(t, string(body), "alt_pq_time")
		} else {
			require.NotNil(t, restored.AltPQTime)
		}
	}
}

func TestAltXMSSTimeIsIndependent(t *testing.T) {
	for _, data := range []string{`{}`, `{"alt_xmss_time":0}`, `{"alt_xmss_time":105,"alt_pq_time":100}`} {
		var cfg, restored Config
		require.NoError(t, json.Unmarshal([]byte(data), &cfg))
		body, err := json.Marshal(&cfg)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(body, &restored))
		require.Equal(t, cfg.AltXMSSTime, restored.AltXMSSTime)
		require.Equal(t, cfg.AltPQTime, restored.AltPQTime)
		if cfg.AltXMSSTime == nil {
			require.NotContains(t, string(body), "alt_xmss_time")
		}
	}
}
