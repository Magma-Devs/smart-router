package chainlib

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// A batch body gets the batch's refusal even when the error names a single subscription method
// (ErrSubscriptionOverHTTP, not ErrSubscriptionInBatchOverHTTP): one object under id null with the
// batch's sentence, as rulebook Part I R-C asks of a refused batch, and no write outcome, since the
// error names no write. Leading whitespace and a UTF-8 byte order mark still open a batch (MAG-5279).
func TestSubscriptionOverHTTP_ABatchBodyGetsTheBatchRefusalWhateverTheError(t *testing.T) {
	const batch = `[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}]`
	for _, tc := range []struct {
		name  string
		shape failedRelayShape
		body  string
	}{
		{"JSON-RPC", jsonRPCFailedRelay, batch},
		{"JSON-RPC, leading whitespace", jsonRPCFailedRelay, " \n\t" + batch},
		{"JSON-RPC, a UTF-8 byte order mark", jsonRPCFailedRelay, "\xef\xbb\xbf" + batch},
		{"Tendermint POST", tendermintRPCFailedRelay, `[{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := failedRelayReplyFor(nil, fmt.Errorf("refused: %w", ErrSubscriptionOverHTTP), "42", []byte(tc.body), tc.shape, nil)

			require.Equal(t, http.StatusBadRequest, reply.status)
			require.True(t, gjson.ParseBytes(reply.body).IsObject(), "one object, not an array: %s", reply.body)
			require.Equal(t, "null", gjson.GetBytes(reply.body, "id").Raw, "%s", reply.body)
			require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
			require.Equal(t, RouterReplyRequestRefused.Name, gjson.GetBytes(reply.body, "error.data.router_error").String())
			require.Equal(t, "42", gjson.GetBytes(reply.body, "error.data.guid").String())
			require.Equal(t, subscriptionInBatchSentence, gjson.GetBytes(reply.body, "error.message").String())
			require.False(t, gjson.GetBytes(reply.body, "error.data.write_outcome").Exists(), "%s", reply.body)
			require.Empty(t, reply.headers, "a refused read is no write reply")
		})
	}
}
