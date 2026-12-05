package chainlib

import (
	"sort"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// RouteWords is every literal segment of the REST paths parser's spec names: the segments of its
// REST apis' names that are not a {placeholder}, and those of its REST collections' internal
// paths, from every REST collection, a disabled one included, sorted. A request that matches no
// api is labelled by its own path in the router's metrics, and there a segment of 16 or more
// characters is kept only when it is one of these; any other is a value the caller sent
// (metrics.RegisterRouteWords, MAG-5258). nil for a parser with no spec.
func RouteWords(parser ChainParser) []string {
	withWords, ok := parser.(interface{ restRouteWords() []string })
	if !ok {
		return nil
	}
	return withWords.restRouteWords()
}

func (apip *BaseChainParser) restRouteWords() []string {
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
		if collection == nil || collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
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
