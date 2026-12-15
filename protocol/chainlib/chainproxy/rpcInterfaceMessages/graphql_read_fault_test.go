package rpcInterfaceMessages

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestReadFaultInErrorsDocument (MAG-5417): only a read's fault read from a GraphQL errors list is
// held until another provider answers; every other fault, and every reply that is not a fault, is
// not.
func TestReadFaultInErrorsDocument(t *testing.T) {
	read, err := ParseGraphQLMsg([]byte(`{"query":"{ chainIdentifier }"}`))
	require.NoError(t, err)
	write, err := ParseGraphQLMsg([]byte(`{"query":"mutation { executeTransaction(transactionDataBcs: \"AA==\", signatures: []) { effects { status } } }"}`))
	require.NoError(t, err)
	require.True(t, write.IsMutation(), "premise: the write is a mutation")

	const (
		internalError  = `{"data":null,"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`
		requestTimeout = `{"data":null,"errors":[{"message":"took too long","extensions":{"code":"REQUEST_TIMEOUT"}}]}`
		codelessError  = `{"errors":[{"message":"something failed"}]}`
		callersError   = `{"data":null,"errors":[{"message":"bad","extensions":{"code":"BAD_USER_INPUT"}}]}`
		answer         = `{"data":{"chainIdentifier":"35834a8a"}}`
		page           = `<html><body>502 Bad Gateway</body></html>`
	)
	cases := []struct {
		name    string
		message *GraphQLMessage
		status  int
		body    string
		held    bool
	}{
		{"a read's INTERNAL_SERVER_ERROR inside a 200 is held", read, http.StatusOK, internalError, true},
		{"the same errors list under a 500 is held", read, http.StatusInternalServerError, internalError, true},
		{"a read's REQUEST_TIMEOUT inside a 200 is held", read, http.StatusOK, requestTimeout, true},
		{"an errors list no row reads, under a 503, is held: the status table files it a fault", read, http.StatusServiceUnavailable, codelessError, true},

		{"a write's fault is not held", write, http.StatusOK, internalError, false},
		{"a 2xx page is a fault, but not an errors list: not held", read, http.StatusOK, page, false},
		{"a 500 with no GraphQL body is a fault, but not an errors list: not held", read, http.StatusInternalServerError, page, false},
		{"a 2xx without data or errors is a fault, but not an errors list: not held", read, http.StatusOK, `{"data":null}`, false},
		{"the caller's error is no fault", read, http.StatusOK, callersError, false},
		{"an errors list no row reads, inside a 200, is no fault", read, http.StatusOK, codelessError, false},
		{"an errors list under a 429 is throttled, no fault", read, http.StatusTooManyRequests, internalError, false},
		{"an answer is no fault", read, http.StatusOK, answer, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.held, tc.message.ReadFaultInErrorsDocument([]byte(tc.body), tc.status))
		})
	}

	var none *GraphQLMessage
	require.False(t, none.ReadFaultInErrorsDocument([]byte(internalError), http.StatusOK), "a nil message holds nothing")
}
