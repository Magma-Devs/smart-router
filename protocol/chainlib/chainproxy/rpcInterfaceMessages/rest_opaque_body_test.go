package rpcInterfaceMessages

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
)

// A REST body is opaque, printed as its length only, when its Content-Type names a type that is
// neither JSON nor a form nor text, or when it is not valid UTF-8 whatever its Content-Type says
// (MAG-5256).
func TestRESTBodyIsOpaque(t *testing.T) {
	text := []byte(`{"tx_bytes":"dHg="}`)
	binary := []byte{0x84, 0xa4, 0x00, 'a', 0xff}
	for _, c := range []struct {
		name, contentType string
		body              []byte
		opaque            bool
	}{
		{"json", "application/json", text, false},
		{"json with a charset", "application/json; charset=utf-8", text, false},
		{"a +json type", "application/problem+json", text, false},
		{"a form", "application/x-www-form-urlencoded", []byte("tx=AAAA%2B"), false},
		{"plain text", "text/plain;charset=UTF-8", text, false},
		{"no content type, valid UTF-8", "", text, false},
		{"an unreadable content type, valid UTF-8", ";;", text, false},
		{"empty", "application/octet-stream", nil, false},
		{"Aptos BCS", "application/x.aptos.signed_transaction+bcs", []byte("printable bytes"), true},
		{"CBOR", "application/cbor", []byte("printable bytes"), true},
		{"octet stream", "application/octet-stream", []byte("printable bytes"), true},
		{"not UTF-8, no content type", "", binary, true},
		{"not UTF-8, labelled JSON", "application/json", binary, true},
	} {
		require.Equal(t, c.opaque, RESTBodyIsOpaque(c.contentType, c.body), c.name)
	}
}

// A REST write's message takes an opaque body out of a text whole, wherever the text holds it (a
// node's echo, the request payload), before the text rules; a read's text stays as it came.
func TestRestMessage_RedactSignedBytes_TakesAnOpaqueBodyOutWhole(t *testing.T) {
	printable := strings.Repeat("!#$%&()*,-.:;<>?@[]^_{|}~", 4)
	bcs := []pairingtypes.Metadata{{Name: "content-type", Value: "application/x.aptos.signed_transaction+bcs"}}
	write := &RestMessage{Msg: []byte(printable), IsWrite: true}
	write.Headers = bcs
	echo := `{"message":"invalid transaction ` + printable + `"}`
	require.Equal(t, `{"message":"invalid transaction [REDACTED:100]"}`, write.RedactSignedBytes(echo))

	cbor := append(append([]byte{0x84}, printable...), 0xff)
	unlabelled := &RestMessage{Msg: cbor, IsWrite: true}
	require.Equal(t, "payload [REDACTED:102]", unlabelled.RedactSignedBytes("payload "+string(cbor)))

	// relay_end's node_reason makes a reply valid UTF-8 before it is redacted, dropping the invalid
	// bytes, so the body is no longer whole there: each piece of it that reads as text goes.
	stripped := strings.ToValidUTF8(`{"message":"`+string(cbor)+`"}`, "")
	require.Equal(t, `{"message":"[REDACTED:100]"}`, unlabelled.RedactSignedBytes(stripped))

	read := &RestMessage{Msg: []byte(printable)}
	read.Headers = bcs
	require.Equal(t, echo, read.RedactSignedBytes(echo))
}
