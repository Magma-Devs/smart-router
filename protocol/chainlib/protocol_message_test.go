package chainlib

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	types "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsDefaultApi(t *testing.T) {
	t.Run("default api", func(t *testing.T) {
		baseProtocolMessage := &BaseProtocolMessage{
			ChainMessage: &baseChainMessageContainer{
				api: &types.Api{
					Name: "Default-API",
					BlockParsing: types.BlockParser{
						ParserFunc: types.PARSER_FUNC_DEFAULT,
					},
				},
			},
		}

		assert.True(t, baseProtocolMessage.IsDefaultApi())
	})

	t.Run("non-default api - Name is not Default-*", func(t *testing.T) {
		baseProtocolMessage := &BaseProtocolMessage{
			ChainMessage: &baseChainMessageContainer{
				api: &types.Api{
					Name: "API",
					BlockParsing: types.BlockParser{
						ParserFunc: types.PARSER_FUNC_DEFAULT,
					},
				},
			},
		}

		assert.False(t, baseProtocolMessage.IsDefaultApi())
	})

	t.Run("non-default api - BlockParsing is not default", func(t *testing.T) {
		baseProtocolMessage := &BaseProtocolMessage{
			ChainMessage: &baseChainMessageContainer{
				api: &types.Api{
					Name: "Default-API",
					BlockParsing: types.BlockParser{
						ParserFunc: types.PARSER_FUNC_EMPTY,
					},
				},
			},
		}

		assert.False(t, baseProtocolMessage.IsDefaultApi())
	})
}

func TestGetCrossValidationParameters(t *testing.T) {
	t.Run("no headers present - returns defaults with headersPresent=false", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{},
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.False(t, headersPresent)
		assert.Equal(t, common.DefaultCrossValidationParams, params)
	})

	t.Run("nil headers - returns defaults with headersPresent=false", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: nil,
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.False(t, headersPresent)
		assert.Equal(t, common.DefaultCrossValidationParams, params)
	})

	t.Run("valid headers - parses correctly", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "5",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "3",
			},
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.True(t, headersPresent)
		assert.Equal(t, 5, params.MaxParticipants)
		assert.Equal(t, 3, params.AgreementThreshold)
		// A header-driven request has no group-diversity header, so it must resolve to exactly one group —
		// matching DefaultCrossValidationParams. A zero here would mean "0 groups required" to any consumer
		// that compares len(groups) >= MinGroups without the >1 guard.
		assert.Equal(t, 1, params.MinGroups)
	})

	t.Run("threshold equals max - valid", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "3",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "3",
			},
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.True(t, headersPresent)
		assert.Equal(t, 3, params.MaxParticipants)
		assert.Equal(t, 3, params.AgreementThreshold)
	})

	t.Run("only max-participants header - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "5",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "agreement-threshold header is required")
	})

	t.Run("only agreement-threshold header - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "3",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "max-participants header is required")
	})

	t.Run("threshold greater than max - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "3",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "5",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "cannot be greater than max-participants")
	})

	t.Run("invalid max-participants (not a number) - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "invalid",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "3",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "invalid cross-validation max-participants")
	})

	t.Run("invalid agreement-threshold (not a number) - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "5",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "invalid",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "invalid cross-validation agreement-threshold")
	})

	t.Run("max-participants zero - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "0",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "0",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "must be a positive integer")
	})

	t.Run("negative max-participants - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "-1",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "1",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "must be a positive integer")
	})

	t.Run("agreement-threshold zero - error", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "5",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "0",
			},
		}

		_, headersPresent, err := bpm.GetCrossValidationParameters()
		require.Error(t, err)
		assert.True(t, headersPresent)
		assert.Contains(t, err.Error(), "must be a positive integer")
	})

	t.Run("minimum valid values (1, 1) - valid", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "1",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "1",
			},
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.True(t, headersPresent)
		assert.Equal(t, 1, params.MaxParticipants)
		assert.Equal(t, 1, params.AgreementThreshold)
	})

	t.Run("large valid values - valid", func(t *testing.T) {
		bpm := &BaseProtocolMessage{
			directiveHeaders: map[string]string{
				common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "100",
				common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "51",
			},
		}

		params, headersPresent, err := bpm.GetCrossValidationParameters()
		require.NoError(t, err)
		assert.True(t, headersPresent)
		assert.Equal(t, 100, params.MaxParticipants)
		assert.Equal(t, 51, params.AgreementThreshold)
	})
}

// A cross-validation header the router cannot use is refused with the router's sentence for the
// caller (common.RouterSentence), a value the caller must fix (common.IsCallerRefusal), which the
// gRPC listener answers INVALID_ARGUMENT with alone.
func TestGetCrossValidationParameters_ARefusalIsTheRoutersSentence(t *testing.T) {
	for _, tc := range []struct {
		headers  map[string]string
		sentence string
	}{
		{map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "0", common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "1"}, "invalid cross-validation max-participants: must be a positive integer"},
		{map[string]string{common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "1"}, "cross-validation max-participants header is required when using cross-validation"},
		{map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "3", common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "0"}, "invalid cross-validation agreement-threshold: must be a positive integer"},
		{map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "3"}, "cross-validation agreement-threshold header is required when using cross-validation"},
		{map[string]string{common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS: "3", common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "5"}, "cross-validation agreement-threshold cannot be greater than max-participants"},
	} {
		_, present, err := (&BaseProtocolMessage{directiveHeaders: tc.headers}).GetCrossValidationParameters()
		require.True(t, present)
		var sentence common.RouterSentence
		require.ErrorAs(t, err, &sentence)
		require.Equal(t, tc.sentence, sentence.RouterSentence())
		require.True(t, common.IsCallerRefusal(sentence), "%s", tc.sentence)
	}
}

// TestCrossValidationGroups reads the router-cross-validation-groups header (MAG-6214).
func TestCrossValidationGroups(t *testing.T) {
	with := func(headers map[string]string) ProtocolMessage {
		return &BaseProtocolMessage{directiveHeaders: headers}
	}

	groups, present, err := CrossValidationGroups(with(nil))
	require.NoError(t, err)
	assert.False(t, present)
	assert.Empty(t, groups)

	groups, present, err = CrossValidationGroups(with(map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: " external ,vendors,, external"}))
	require.NoError(t, err)
	assert.True(t, present)
	assert.Equal(t, []string{"external", "vendors"}, groups)

	// A header that names no group is the caller's mistake, and is answered as the other
	// cross-validation header mistakes are.
	for _, empty := range []string{"", "  ", ",", " , ,"} {
		groups, present, err = CrossValidationGroups(with(map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: empty}))
		require.ErrorIs(t, err, ErrInvalidCrossValidationHeaders, "value %q", empty)
		assert.True(t, present)
		assert.Empty(t, groups)
	}

	require.ErrorIs(t, CrossValidationGroupsWithoutCrossValidationError(), ErrInvalidCrossValidationHeaders)
}
