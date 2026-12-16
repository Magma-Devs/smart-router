package utils

import (
	"net/url"
	"strings"
)

// RedactCredentials withholds the credentials in s and leaves the rest of it as it is: every value
// the configuration registered (RegisterSecrets, RegisterSecretCandidates), in any form; and in a
// url with a scheme, its userinfo, and each path segment, query value and fragment that looks like a
// key (looksLikeSecret) or sits under a query parameter named for a credential.
//
// Unlike RedactSecrets it does not cut a url after its host, so text that only reads like a path
// keeps what the caller needs from it: a gRPC method name ("pkg.Service/Method") and a type url
// ("type.googleapis.com/google.rpc.ErrorInfo"), neither of which has a scheme, and a help link's
// path. Meant for the structured details a node attaches to its answer (gRPC status details,
// MAG-5129); a message or a body keeps RedactSecrets.
//
// It reads a url's query as RedactSecrets reads it in a text with no value in escaped quotes
// (rawURLInText): such a value ends the url, and what follows is read as text. Read whole, the value
// can pair the raw quotes after it differently, and a parameter after them would fall outside every
// url, so RedactCredentials, which reads a text once, does not read it whole.
func RedactCredentials(s string) string {
	s = configuredSecrets.Load().replace(s)
	if !strings.Contains(s, "://") {
		return s
	}
	return rawURLInText.ReplaceAllStringFunc(s, redactURLCredentials)
}

// RedactCredentialsBytes is RedactCredentials for bytes. It returns b itself when there is nothing
// to withhold.
func RedactCredentialsBytes(b []byte) []byte {
	if len(b) == 0 {
		return b
	}
	text := string(b)
	if redacted := RedactCredentials(text); redacted != text {
		return []byte(redacted)
	}
	return b
}

// redactURLCredentials drops a url's userinfo and masks each path segment, query value and fragment
// that holds a credential (credentialPart, credentialQuery). The rest is kept as written.
func redactURLCredentials(raw string) string {
	i := strings.Index(raw, "://")
	if i < 0 {
		return raw
	}
	scheme, rest := raw[:i+3], raw[i+3:]
	end := len(rest)
	if j := strings.IndexAny(rest, "/?#"); j >= 0 {
		end = j
	}
	authority, path := rest[:end], rest[end:]
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		authority = authority[at+1:]
	}
	query, fragment := "", ""
	if j := strings.IndexByte(path, '#'); j >= 0 {
		path, fragment = path[:j], path[j:]
	}
	if j := strings.IndexByte(path, '?'); j >= 0 {
		path, query = path[:j], path[j:]
	}
	segments := strings.Split(path, "/")
	for k, segment := range segments {
		if credentialPart(segment) {
			segments[k] = RedactedMark
		}
	}
	path = strings.Join(segments, "/")
	if query != "" {
		query = "?" + credentialQuery(query[1:])
	}
	if fragment != "" && credentialPart(fragment[1:]) {
		fragment = "#" + RedactedMark
	}
	return scheme + authority + path + query + fragment
}

// credentialQuery masks the values of a raw query that hold a credential: a value under a parameter
// named for one (credentialName), or one that looks like a key. Pairs are split on "&" and ";", as
// RedactSecrets reads a query, and the separators are kept.
func credentialQuery(rawQuery string) string {
	var out strings.Builder
	start := 0
	for k := 0; k <= len(rawQuery); k++ {
		if k < len(rawQuery) && rawQuery[k] != '&' && rawQuery[k] != ';' {
			continue
		}
		pair := rawQuery[start:k]
		if eq := strings.IndexByte(pair, '='); eq >= 0 {
			if name, value := pair[:eq], pair[eq+1:]; credentialName(name) || credentialPart(value) {
				pair = name + "=" + RedactedMark
			}
		} else if credentialPart(pair) {
			pair = RedactedMark
		}
		out.WriteString(pair)
		if k < len(rawQuery) {
			out.WriteByte(rawQuery[k])
		}
		start = k + 1
	}
	return out.String()
}

// credentialName reports whether a query parameter's name says its value is a credential.
func credentialName(name string) bool {
	if unescaped, err := url.QueryUnescape(name); err == nil {
		name = unescaped
	}
	lower := strings.ToLower(name)
	for _, word := range []string{"key", "token", "secret", "pass", "auth", "sig", "credential", "session"} {
		if strings.Contains(lower, word) {
			return true
		}
	}
	return false
}

// credentialPart reports whether a url part looks like a key (looksLikeSecret), read unescaped.
func credentialPart(part string) bool {
	if unescaped, err := url.PathUnescape(part); err == nil {
		part = unescaped
	}
	return looksLikeSecret(part)
}
