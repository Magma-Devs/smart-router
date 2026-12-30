package rpcInterfaceMessages

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// scanStringByteByByte is scanString as a loop over every byte: the reference the scan is compared
// with.
func scanStringByteByByte(data []byte, pos int) (contentEnd int, tokenEnd int, err error) {
	if pos >= len(data) || data[pos] != '"' {
		return 0, 0, fmt.Errorf("expected '\"' at position %d", pos)
	}
	i := pos + 1
	for i < len(data) {
		switch data[i] {
		case '"':
			return i, i + 1, nil
		case '\\':
			if i+1 >= len(data) {
				return 0, 0, errors.New("truncated escape sequence")
			}
			switch esc := data[i+1]; esc {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				i += 2
			case 'u':
				if i+6 > len(data) {
					return 0, 0, errors.New("truncated \\u escape")
				}
				i += 6
			default:
				return 0, 0, fmt.Errorf("invalid escape \\%c at position %d", esc, i+1)
			}
		default:
			i++
		}
	}
	return 0, 0, errors.New("truncated string")
}

func requireSameStringScan(t *testing.T, data []byte, pos int) {
	t.Helper()
	wantContent, wantToken, wantErr := scanStringByteByByte(data, pos)
	content, token, err := scanString(data, pos)
	if content != wantContent || token != wantToken || fmt.Sprint(err) != fmt.Sprint(wantErr) {
		t.Fatalf("%q at %d: got (%d, %d, %v), byte by byte (%d, %d, %v)", data, pos, content, token, err, wantContent, wantToken, wantErr)
	}
}

// Every string of up to six of the bytes the scan tells apart, alone and after a plain run that moves
// them across the eight-byte steps, with and without more bytes behind them: end, token and error are the same.
func TestScanString_MatchesTheByteLoop(t *testing.T) {
	alphabet := []byte(`"\uxn{`)
	compared := 0
	var walk func(data []byte, left int)
	walk = func(data []byte, left int) {
		compared++
		requireSameStringScan(t, data, 0)
		for _, tail := range []string{strings.Repeat("y", 9), strings.Repeat("y", 9) + `\n"`} {
			requireSameStringScan(t, append(bytes.Clone(data), tail...), 0)
		}
		if left == 0 {
			return
		}
		for _, b := range alphabet {
			walk(append(data[:len(data):len(data)], b), left-1)
		}
	}
	for _, plain := range []int{0, 3, 7, 8, 9} {
		walk([]byte(`"`+strings.Repeat("x", plain)), 6)
	}
	require.Greater(t, compared, 200_000)

	// A \u escape is six bytes whatever they are, so it can step over a quote.
	for _, data := range []string{`"\u"abc"`, `"\u12"4x" "`, `"\u"abc`, `"a\u"\"\"\"b"`, `x"a"`, ``} {
		for pos := range len(data) + 1 {
			requireSameStringScan(t, []byte(data), pos)
		}
	}
}

// The bytes one away from a quote and a backslash, and those with the top bit set, are plain, wherever
// they stand in an eight-byte step and whatever stands beside them.
func TestScanString_EveryByteValueInEveryPlace(t *testing.T) {
	for first := range 256 {
		for second := range 256 {
			for at := range 8 {
				data := []byte(`"aaaaaaaaaaaaaaaa"aaaaaaaa`)
				data[1+at], data[2+at] = byte(first), byte(second)
				requireSameStringScan(t, data, 0)
			}
		}
	}
}

func FuzzScanString_MatchesTheByteLoop(f *testing.F) {
	for _, seed := range []string{`"abc" rest`, `"a\"b\\"`, `"\u"abc"`, `"\q"`, `"\`, `"\u12`, `"abc`} {
		f.Add([]byte(seed), 0)
	}
	f.Fuzz(func(t *testing.T, data []byte, pos int) {
		if pos < 0 {
			return
		}
		requireSameStringScan(t, data, pos)
	})
}

// A long string of escapes is read in one pass: a search for the closing quote on every escape would
// take minutes here.
func TestScanString_EscapesAreReadInOnePass(t *testing.T) {
	for _, escape := range []string{`\n`, `\"`, `\\`, `\u0041`, `xxxxxxxxx\n`} {
		data := []byte(`"` + strings.Repeat(escape, (8<<20)/len(escape)) + `"`)
		start := time.Now()
		content, _, err := scanString(data, 0)
		require.NoError(t, err)
		require.Equal(t, len(data)-1, content)
		require.Less(t, time.Since(start), 5*time.Second, escape)
	}
}

func BenchmarkScanJsonrpcEnvelope(b *testing.B) {
	for _, shape := range []struct{ name, element string }{
		{"solana_like", `{"meta":{"fee":5000,"err":null,"preBalances":[1461600,1],"logMessages":["Program ComputeBudget111111111111111111111111111111 invoke [1]","Program log: Instruction: Swap"]},"transaction":{"signatures":["` + strings.Repeat("5", 88) + `"],"message":{"accountKeys":["` + strings.Repeat("7", 44) + `","` + strings.Repeat("8", 44) + `"],"instructions":[{"accounts":[0,1],"data":"3Bxs4h24hBtQy9rw","programIdIndex":5}]}}}`},
		{"evm_logs", `{"address":"0x` + strings.Repeat("a", 40) + `","topics":["0x` + strings.Repeat("b", 64) + `","0x` + strings.Repeat("c", 64) + `"],"data":"0x` + strings.Repeat("0", 256) + `","blockNumber":"0x1b4","logIndex":"0x1","removed":false}`},
		{"short_strings", `{"a":"0x1","b":"0x22","c":"x","d":"","e":"yes"}`},
		{"escaped", `"{\"a\":\"b\",\"c\":\"d\"}\n"`},
	} {
		body := []byte(`{"jsonrpc":"2.0","id":1,"result":[` + strings.TrimSuffix(strings.Repeat(shape.element+",", 1<<20/len(shape.element)), ",") + `]}`)
		b.Run(shape.name, func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			for b.Loop() {
				if scan, err := scanJsonrpcEnvelope(body); err != nil || !scan.hasResult {
					b.Fatal(err)
				}
			}
		})
	}
	small := []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1b4"}`)
	b.Run("small_reply", func(b *testing.B) {
		b.SetBytes(int64(len(small)))
		for b.Loop() {
			if scan, err := scanJsonrpcEnvelope(small); err != nil || !bytes.Equal(scan.resultBytes, []byte(`"0x1b4"`)) {
				b.Fatal(err)
			}
		}
	})
}
