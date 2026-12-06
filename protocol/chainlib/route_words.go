package chainlib

import (
	"sort"
	"strings"
)

// RouteWords is every literal segment of the paths and method names parser's spec serves on
// apiInterface: the "/"-separated segments of its api names that are not a {placeholder}, and those
// of its collections' internal paths, from every collection of that interface, a disabled one
// included, sorted. A request that names its method by URL (REST, a Tendermint URI) and matches no
// api is labelled by its own name in the router's metrics, and there a segment of 16 or more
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
