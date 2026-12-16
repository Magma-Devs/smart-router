package routersession

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/valyala/fasthttp"
)

// errContentCodingNotDecoded is a content coding the router does not decode.
var errContentCodingNotDecoded = errors.New("content coding the router does not decode")

// maxDecodedBodyBytes bounds a body decoded from its Content-Encoding. A few compressed bytes can
// decode to gigabytes, and the decoded body is held whole to be read and masked. The bound is the
// largest reply the router reads into one buffer on the upstream's word (maxPresizedResponseBytes),
// set above the block replies these routers serve; an error body is far smaller. A body that
// decodes past it is one the router cannot decode.
const maxDecodedBodyBytes = maxPresizedResponseBytes

// contentCodings is the content codings header's Content-Encoding names, in the order the upstream
// applied them: its lines read as one list (RFC 9110 5.3), each coding in lower case, identity and
// empty entries left out. Nil when it names none.
func contentCodings(header http.Header) []string {
	var codings []string
	for _, line := range header.Values("Content-Encoding") {
		for _, coding := range strings.Split(line, ",") {
			if coding = strings.ToLower(strings.TrimSpace(coding)); coding != "" && coding != "identity" {
				codings = append(codings, coding)
			}
		}
	}
	return codings
}

// decodeContentCodings is body decoded from codings, the coding applied last decoded first (RFC
// 9110 8.4). The router decodes the codings it reads in a request body (decodeRequestBody in
// chainlib), gzip (x-gzip), deflate and br (brotli), and zstd, each with the decoder the router
// already links: the web framework's. An empty body is empty in any coding. Any other coding, a body
// that does not decode as its coding says, and one that decodes past maxDecodedBodyBytes, is an
// error.
func decodeContentCodings(body []byte, codings []string) ([]byte, error) {
	decoded := body
	for i := len(codings) - 1; i >= 0 && len(decoded) > 0; i-- {
		var err error
		switch codings[i] {
		case "gzip", "x-gzip":
			decoded, err = fasthttp.AppendGunzipBytesWithLimit(nil, decoded, maxDecodedBodyBytes)
		case "deflate":
			decoded, err = fasthttp.AppendInflateBytesWithLimit(nil, decoded, maxDecodedBodyBytes)
		case "br", "brotli":
			decoded, err = fasthttp.AppendUnbrotliBytesWithLimit(nil, decoded, maxDecodedBodyBytes)
		case "zstd":
			decoded, err = fasthttp.AppendUnzstdBytesWithLimit(nil, decoded, maxDecodedBodyBytes)
		default:
			err = errContentCodingNotDecoded
		}
		if err != nil {
			return nil, fmt.Errorf("decoding %s: %w", codings[i], err)
		}
	}
	return decoded, nil
}
