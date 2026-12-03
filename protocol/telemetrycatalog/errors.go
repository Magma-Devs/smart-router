package telemetrycatalog

import "github.com/magma-Devs/smart-router/protocol/common"

// ErrorCodes lists the registry's verdicts, in the order given.
func ErrorCodes(routerErrors []*common.RouterError) []ErrorCode {
	codes := make([]ErrorCode, 0, len(routerErrors))
	for _, routerError := range routerErrors {
		codes = append(codes, ErrorCode{
			Code:        routerError.Code,
			Name:        routerError.Name,
			Category:    routerError.Category.String(),
			SubCategory: routerError.SubCategory.String(),
			Retryable:   routerError.Retryable,
			Description: routerError.Description,
		})
	}
	return codes
}
