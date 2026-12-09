package chainlib

import (
	"sort"
	"strings"
)

// RouteWords is every literal segment of the paths and method names parser's spec serves on
// apiInterface: the "/"-separated segments of its api names that are not a {placeholder}, and those
// of its collections' internal paths, from every collection of that interface, a disabled one
// included, sorted. A REST request names its api by URL, and one that matches no api is labelled by
// its own path in the router's metrics, and there a segment of 16 or more
// characters is kept only when it is one of these; any other is a value the caller sent
// (metrics.RegisterRouteWords, MAG-5258). nil for a parser with no spec.
func RouteWords(parser ChainParser, apiInterface string) []string {
	withWords, ok := parser.(interface {
		routeWords(apiInterface string) []string
	})
	if !ok {
		return nil
	}
	return withWords.routeWords(apiInterface)
}

func (apip *BaseChainParser) routeWords(apiInterface string) []string {
	if apip == nil {
		return nil
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	seen := map[string]struct{}{}
	addPath := func(path string) {
		for _, segment := range strings.Split(path, "/") {
			if segment == "" || strings.ContainsAny(segment, "{}") {
				continue
			}
			seen[segment] = struct{}{}
		}
	}
	for _, collection := range apip.spec.ApiCollections {
		if collection == nil || collection.CollectionData.ApiInterface != apiInterface {
			continue
		}
		addPath(collection.CollectionData.InternalPath)
		for _, api := range collection.Apis {
			if api != nil {
				addPath(api.Name)
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	words := make([]string, 0, len(seen))
	for word := range seen {
		words = append(words, word)
	}
	sort.Strings(words)
	return words
}

// LongestApiName is the length, in bytes, of the longest api name parser's spec lists, on any of its
// interfaces, from every collection, a disabled one included; 0 for a parser with no spec. A method
// label that names an unmatched api by a name longer than this is no listed name
// (metrics.RegisterLongestListedMethod). It reads the whole spec, not the parser's interface, so a
// chain's bound is the same whichever of its interfaces the router serves.
func LongestApiName(parser ChainParser) int {
	withNames, ok := parser.(interface {
		longestApiName() int
	})
	if !ok {
		return 0
	}
	return withNames.longestApiName()
}

func (apip *BaseChainParser) longestApiName() int {
	if apip == nil {
		return 0
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	longest := 0
	for _, collection := range apip.spec.ApiCollections {
		if collection == nil {
			continue
		}
		for _, api := range collection.Apis {
			if api != nil && len(api.Name) > longest {
				longest = len(api.Name)
			}
		}
	}
	return longest
}
