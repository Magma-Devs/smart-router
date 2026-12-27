package redisstore

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	relaytypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// SetEntry reports the size of the value the backend holds for the entry, and only for a write the
// backend took.
func TestSetEntryReportsTheStoredSize(t *testing.T) {
	store, mr := newTestStore(t)
	envelope := &core.Envelope{Response: relaytypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)}, SeenBlock: 7}

	var size int
	require.NoError(t, store.SetEntry(WithStoredSize(context.Background(), &size), "entry", envelope, time.Minute))
	stored, err := mr.Get(store.key("entry"))
	require.NoError(t, err)
	require.Equal(t, len(stored), size, "the size is the stored value's")
	require.Greater(t, size, len(envelope.Response.Data), "the value is the body inside its envelope")

	require.NoError(t, store.SetEntry(context.Background(), "no-size-asked", envelope, time.Minute),
		"a write whose caller asks for no size is unchanged")

	mr.Close()
	size = -1
	require.Error(t, store.SetEntry(WithStoredSize(context.Background(), &size), "refused", envelope, time.Minute))
	require.Equal(t, -1, size, "a write the backend did not take reports no size")
}
