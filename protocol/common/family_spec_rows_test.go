package common

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"regexp/syntax"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
)

// The family check (PRD §8.2 "Families", MAG-5607): until the switch deletes the family tables,
// the error rows a chain gets from its spec, through every import, must give the verdicts the
// family rows on main give it. Step 1 copied six family tables (SpecRowFamilies) into their root
// specs, and this keeps the two equal while both exist.
//
// Every comparison runs the router's own order (ClassifyInOrderIn) on the same reply twice: once with
// the chain's effective policy and once with none, which is main's verdict. Both run in the chain's
// scope, as the router reads its replies (ChainScopeOf): its family, and the EVM node software's
// rows wherever its spec enables eth_sendRawTransaction, whatever its family. The replies cover what
// a row can be narrowed by: each code a row or a family row reads (where a code can reach the
// record), each phrase or regex sample on its own, with detail after it and after other words (so
// an anchor shows), each code with each phrase and each pair of phrases (so a reordered row shows),
// each text a detail row reads in the error's detail, each path a GraphQL row reads; on reads and
// writes, under each status the interface answers with, any a row names and any a family row needs,
// for the generic method and every method a row names. These fail:
//   - a reply whose verdict differs, or whose write is read as landed on one side only (a spec row
//     the family doesn't have, or one that runs before the family's);
//   - a family row that decides a reply on main where no spec row does (PRD §8.2: counted at the
//     family stage, even when a transport row would give the same final verdict);
//   - a write verdict or write_rows (Step 1 moves the tables as they are, and they give none), an
//     answer row, a PRD §2.5 graph error, and a section the router can't read, whose chains run on
//     the router's own rules with their rows compared nowhere.
//
// A row's class and reason are the validator's (cmd/specvalidate), not this check's. A difference
// PRD §8.2 lets stand is declared in declaredDifferences.

// familiesNotYetInSpecs are the family tables on main that Step 1 did not move into lava-specs:
// they arrived after the PRD's baseline (Tron #781, Stellar #784, Aptos #829). They move into their
// specs before reads (PRD §7 Step 2) and stay listed here until the tables are deleted, so the side
// by side never compares them; a chain of theirs is still compared here wherever a spec gives it
// rows. TestFamilyCheck_EveryFamilyTableIsComparedOrDeclared fails, in the required
// unit tests, when main gains a family table listed in neither this nor SpecRowFamilies.
var familiesNotYetInSpecs = []ChainFamily{ChainFamilyTron, ChainFamilyStellar, ChainFamilyAptos}

// interfaceTablesNotYetInSpecs are the family tables keyed by interface on main
// (chainInterfaceErrorMappings) that are not in lava-specs, each with what it holds. #813 made them
// from the generic REST table's node-software rows, after Step 1's baseline, so no Step 1 root
// carries them. The check doesn't compare them against spec rows: no reply is built from them, and a
// spec row is not required for one of their rows (the CosmosSDK family table is, but not its REST
// list). Both sides of every comparison still read them, so a spec row that gives one of their
// replies another verdict shows on the replies built from that row.
// TestFamilyCheck_EveryFamilyTableIsComparedOrDeclared fails, in the required unit tests, when main
// gains a list keyed by interface that isn't named here, or loses one that is.
var interfaceTablesNotYetInSpecs = map[ChainFamily]map[TransportType]string{
	ChainFamilySubstrate:  {TransportREST: "the Substrate API Sidecar's REST rows"},
	ChainFamilyCosmosSDK:  {TransportREST: "the Cosmos SDK gRPC-gateway's REST rows"},
	ChainFamilyEVM:        {TransportREST: "nodeos's REST row and the gRPC-gateway's REST rows, for EOS and CANTO"},
	ChainFamilyMultiversX: {TransportREST: "the MultiversX gateway's REST row"},
	ChainFamilyTON:        {TransportREST: "toncenter's REST rows"},
	ChainFamilyUnknown:    {TransportREST: "every node software's REST rows, for a chain with no family"},
}

// declaredDifferences are the differences PRD §8.2 lets stand once declared, keyed by the start of
// the difference's line, with the reason as the value. Appendix B's differences are closed at Step 1
// (STRKS imports STRK; NAMTSE, THORCHAIN and the four jsonrpc Cosmos chains carry their own rows;
// CANTO stops inheriting), except its five disabled Cosmos roots, which no router serves and the
// check leaves out. What is declared here now is a difference a lava-specs change makes on purpose,
// with that change as its reason. A key runs through the family's verdict and the " (for example"
// that follows it, so it covers that verdict and no longer one. A row's write verdict that no family
// row gives has no example: its key runs through "give none", with the row's verdict inside it, so
// it covers that verdict and no other. A declaration that no longer matches a difference fails, so
// the list can't go stale. A change that makes the same differences on many chains is declared once,
// in declaredGroups, and joined here with a key for each chain.
var declaredDifferences = withDeclaredGroups(map[string]string{
	"CARDANO rest: spec row blockfrost.not_found gives class C3/not_found where the Cardano family gives NODE_DATA_NOT_HELD (for example":                            blockfrostNotFoundDifference,
	"CARDANOT rest: spec row blockfrost.not_found gives class C3/not_found where the Cardano family gives NODE_DATA_NOT_HELD (for example":                           blockfrostNotFoundDifference,
	"CARDANO rest: spec row cardano.all_inputs_spent gives CHAIN_DOUBLE_SPEND where the Cardano family gives USER_INVALID_REQUEST (for example":                      cardanoAllInputsSpentDifference,
	"CARDANOT rest: spec row cardano.all_inputs_spent gives CHAIN_DOUBLE_SPEND where the Cardano family gives USER_INVALID_REQUEST (for example":                     cardanoAllInputsSpentDifference,
	"TEZOS rest: spec row tezos.invalid_signature gives CHAIN_INVALID_SIGNATURE where the Tezos family gives NODE_INTERNAL_ERROR (for example":                       tezosInvalidSignatureDifference,
	"TEZOS rest: spec row tezos.invalid_signature gives CHAIN_INVALID_SIGNATURE where the Tezos family gives USER_INVALID_REQUEST (for example":                      tezosInvalidSignatureDifference,
	"TEZOS: row tezos.invalid_signature gives a write verdict (refused_it); the Tezos family's rows give none":                                                       tezosInvalidSignatureWriteDifference,
	"TEZOST rest: spec row tezos.invalid_signature gives CHAIN_INVALID_SIGNATURE where the Tezos family gives NODE_INTERNAL_ERROR (for example":                      tezosInvalidSignatureDifference,
	"TEZOST rest: spec row tezos.invalid_signature gives CHAIN_INVALID_SIGNATURE where the Tezos family gives USER_INVALID_REQUEST (for example":                     tezosInvalidSignatureDifference,
	"TEZOST: row tezos.invalid_signature gives a write verdict (refused_it); the Tezos family's rows give none":                                                      tezosInvalidSignatureWriteDifference,
	"XLM rest: spec row stellar.not_found gives class C3/not_found where the Stellar family gives NODE_DATA_NOT_HELD (for example":                                   stellarNotFoundDifference,
	"XLM rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives CHAIN_MEMPOOL_FULL (for example":                              stellarBadSequenceDifference,
	"XLM rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives CHAIN_TX_REJECTED (for example":                               stellarBadSequenceDifference,
	"XLM rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives USER_INVALID_REQUEST (for example":                            stellarBadSequenceDifference,
	"XLMT rest: spec row stellar.not_found gives class C3/not_found where the Stellar family gives NODE_DATA_NOT_HELD (for example":                                  stellarNotFoundDifference,
	"XLMT rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives CHAIN_MEMPOOL_FULL (for example":                             stellarBadSequenceDifference,
	"XLMT rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives CHAIN_TX_REJECTED (for example":                              stellarBadSequenceDifference,
	"XLMT rest: spec row stellar.tx_bad_seq gives CHAIN_INVALID_SEQUENCE where the Stellar family gives USER_INVALID_REQUEST (for example":                           stellarBadSequenceDifference,
	"BTC rest: spec row bitcoin.rest_already_in_block_chain gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":   bitcoinRESTBroadcastDifference,
	"BTC rest: spec row bitcoin.rest_already_in_utxo_set gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":      bitcoinRESTBroadcastDifference,
	"BTC rest: spec row bitcoin.rest_inputs_missing_or_spent gives CHAIN_BITCOIN_VERIFY_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":      bitcoinRESTBroadcastDifference,
	"BTC rest: spec row bitcoin.rest_tx_decode_failed gives CHAIN_BITCOIN_DESERIALIZATION_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":    bitcoinRESTBroadcastDifference,
	"BTCT rest: spec row bitcoin.rest_already_in_block_chain gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":  bitcoinRESTBroadcastDifference,
	"BTCT rest: spec row bitcoin.rest_already_in_utxo_set gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":     bitcoinRESTBroadcastDifference,
	"BTCT rest: spec row bitcoin.rest_inputs_missing_or_spent gives CHAIN_BITCOIN_VERIFY_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":     bitcoinRESTBroadcastDifference,
	"BTCT rest: spec row bitcoin.rest_tx_decode_failed gives CHAIN_BITCOIN_DESERIALIZATION_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":   bitcoinRESTBroadcastDifference,
	"BTCT4 rest: spec row bitcoin.rest_already_in_block_chain gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example": bitcoinRESTBroadcastDifference,
	"BTCT4 rest: spec row bitcoin.rest_already_in_utxo_set gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":    bitcoinRESTBroadcastDifference,
	"BTCT4 rest: spec row bitcoin.rest_inputs_missing_or_spent gives CHAIN_BITCOIN_VERIFY_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":    bitcoinRESTBroadcastDifference,
	"BTCT4 rest: spec row bitcoin.rest_tx_decode_failed gives CHAIN_BITCOIN_DESERIALIZATION_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":  bitcoinRESTBroadcastDifference,
	"BCH rest: spec row bitcoin.rest_already_in_block_chain gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":   bitcoinRESTBroadcastDifference,
	"BCH rest: spec row bitcoin.rest_already_in_utxo_set gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":      bitcoinRESTBroadcastDifference,
	"BCH rest: spec row bitcoin.rest_inputs_missing_or_spent gives CHAIN_BITCOIN_VERIFY_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":      bitcoinRESTBroadcastDifference,
	"BCH rest: spec row bitcoin.rest_tx_decode_failed gives CHAIN_BITCOIN_DESERIALIZATION_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":    bitcoinRESTBroadcastDifference,
	"BCHT rest: spec row bitcoin.rest_already_in_block_chain gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":  bitcoinRESTBroadcastDifference,
	"BCHT rest: spec row bitcoin.rest_already_in_utxo_set gives CHAIN_BITCOIN_ALREADY_IN_CHAIN where the Bitcoin family gives USER_INVALID_REQUEST (for example":     bitcoinRESTBroadcastDifference,
	"BCHT rest: spec row bitcoin.rest_inputs_missing_or_spent gives CHAIN_BITCOIN_VERIFY_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":     bitcoinRESTBroadcastDifference,
	"BCHT rest: spec row bitcoin.rest_tx_decode_failed gives CHAIN_BITCOIN_DESERIALIZATION_ERROR where the Bitcoin family gives USER_INVALID_REQUEST (for example":   bitcoinRESTBroadcastDifference,

	"KOII jsonrpc: spec row solana.long_term_words_under_invalid_request gives USER_INVALID_REQUEST where the Solana family gives NODE_REFUSED_REQUEST (for example":    solanaLongTermWordsUnderRequestErrorDifference,
	"KOII jsonrpc: spec row solana.long_term_words_under_parse_error gives USER_PARSE_ERROR where the Solana family gives NODE_PARSE_ERROR (for example":                solanaLongTermWordsUnderRequestErrorDifference,
	"KOIIT jsonrpc: spec row solana.long_term_words_under_invalid_request gives USER_INVALID_REQUEST where the Solana family gives NODE_REFUSED_REQUEST (for example":   solanaLongTermWordsUnderRequestErrorDifference,
	"KOIIT jsonrpc: spec row solana.long_term_words_under_parse_error gives USER_PARSE_ERROR where the Solana family gives NODE_PARSE_ERROR (for example":               solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANA jsonrpc: spec row solana.long_term_words_under_invalid_request gives USER_INVALID_REQUEST where the Solana family gives NODE_REFUSED_REQUEST (for example":  solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANA jsonrpc: spec row solana.long_term_words_under_parse_error gives USER_PARSE_ERROR where the Solana family gives NODE_PARSE_ERROR (for example":              solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANAD jsonrpc: spec row solana.long_term_words_under_invalid_request gives USER_INVALID_REQUEST where the Solana family gives NODE_REFUSED_REQUEST (for example": solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANAD jsonrpc: spec row solana.long_term_words_under_parse_error gives USER_PARSE_ERROR where the Solana family gives NODE_PARSE_ERROR (for example":             solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANAT jsonrpc: spec row solana.long_term_words_under_invalid_request gives USER_INVALID_REQUEST where the Solana family gives NODE_REFUSED_REQUEST (for example": solanaLongTermWordsUnderRequestErrorDifference,
	"SOLANAT jsonrpc: spec row solana.long_term_words_under_parse_error gives USER_PARSE_ERROR where the Solana family gives NODE_PARSE_ERROR (for example":             solanaLongTermWordsUnderRequestErrorDifference,

	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                     polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                    polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives UNKNOWN_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives NODE_INTERNAL_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives UNKNOWN_ERROR (for example":                              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                     polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                           polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives NODE_INTERNAL_ERROR (for example":             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives UNKNOWN_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                           polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives NODE_INTERNAL_ERROR (for example":                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives UNKNOWN_ERROR (for example":                      polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                           polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives UNKNOWN_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives NODE_INTERNAL_ERROR (for example":  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives UNKNOWN_ERROR (for example":        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives NODE_INTERNAL_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives UNKNOWN_ERROR (for example":                                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives UNKNOWN_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives NODE_INTERNAL_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives UNKNOWN_ERROR (for example":                               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUB rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                    sidecarSubmitDifference,
	"POLKADOTASSETHUB rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives USER_INVALID_REQUEST (for example":                   sidecarSubmitDifference,
	"POLKADOTASSETHUB rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 sidecarSubmitDifference,
	"POLKADOTASSETHUB rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives USER_INVALID_REQUEST (for example":                sidecarSubmitDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                    polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives UNKNOWN_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                      polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives UNKNOWN_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                    polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives NODE_INTERNAL_ERROR (for example":            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives UNKNOWN_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives NODE_INTERNAL_ERROR (for example":               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives UNKNOWN_ERROR (for example":                     polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives NODE_INTERNAL_ERROR (for example": polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives UNKNOWN_ERROR (for example":       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives NODE_INTERNAL_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives UNKNOWN_ERROR (for example":                               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                      polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives NODE_INTERNAL_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives UNKNOWN_ERROR (for example":                              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBP rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   sidecarSubmitDifference,
	"POLKADOTASSETHUBP rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives USER_INVALID_REQUEST (for example":                  sidecarSubmitDifference,
	"POLKADOTASSETHUBP rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives NODE_INTERNAL_ERROR (for example":                sidecarSubmitDifference,
	"POLKADOTASSETHUBP rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives USER_INVALID_REQUEST (for example":               sidecarSubmitDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_ancient_birth_block gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                    polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_format gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_proof gives CHAIN_INVALID_SIGNATURE where the Substrate family gives UNKNOWN_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_bad_signer gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_call_not_expected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                      polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_cycle_detected gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_exhausts_resources gives class C2/over_limit where the Substrate family gives UNKNOWN_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives NODE_INTERNAL_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_future gives CHAIN_NONCE_TOO_HIGH where the Substrate family gives UNKNOWN_ERROR (for example":                             polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                    polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_future_rejected gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives NODE_INTERNAL_ERROR (for example":            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_immediately_dropped gives CHAIN_MEMPOOL_FULL where the Substrate family gives UNKNOWN_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_invalid gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives NODE_INTERNAL_ERROR (for example":               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_invalid_block_id gives class C3/not_found where the Substrate family gives UNKNOWN_ERROR (for example":                     polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                          polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_no_tags gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                                polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_payment gives CHAIN_INSUFFICIENT_FUNDS where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives NODE_INTERNAL_ERROR (for example": polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_priority_too_low gives CHAIN_TX_REPLACEMENT_UNDERPRICED where the Substrate family gives UNKNOWN_ERROR (for example":       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives NODE_INTERNAL_ERROR (for example":                         polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_stale gives CHAIN_NONCE_TOO_LOW where the Substrate family gives UNKNOWN_ERROR (for example":                               polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives NODE_INTERNAL_ERROR (for example":                 polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_temporarily_banned gives class C3/limit where the Substrate family gives UNKNOWN_ERROR (for example":                       polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives NODE_INTERNAL_ERROR (for example":                  polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_unactionable gives class C3/method_off where the Substrate family gives UNKNOWN_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                      polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_undecodable gives class C2/invalid where the Substrate family gives UNKNOWN_ERROR (for example":                            polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives NODE_INTERNAL_ERROR (for example":                        polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT jsonrpc: spec row substrate.tx_unknown_validity gives class C5/ where the Substrate family gives UNKNOWN_ERROR (for example":                              polkadotAuthorRefusalDifference,
	"POLKADOTASSETHUBT rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives NODE_INTERNAL_ERROR (for example":                   sidecarSubmitDifference,
	"POLKADOTASSETHUBT rest: spec row substrate.sidecar_parse_failed gives class C2/invalid where the Substrate family gives USER_INVALID_REQUEST (for example":                  sidecarSubmitDifference,
	"POLKADOTASSETHUBT rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives NODE_INTERNAL_ERROR (for example":                sidecarSubmitDifference,
	"POLKADOTASSETHUBT rest: spec row substrate.sidecar_submit_refused gives CHAIN_TX_REJECTED where the Substrate family gives USER_INVALID_REQUEST (for example":               sidecarSubmitDifference,
	"FVM jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                      lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives NODE_INTERNAL_ERROR (for example":                                      lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives UNKNOWN_ERROR (for example":                                            lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives NODE_INTERNAL_ERROR (for example":                                lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                          lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives UNKNOWN_ERROR (for example":                                      lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives NODE_INTERNAL_ERROR (for example":                                   lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                             lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives UNKNOWN_ERROR (for example":                                         lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.height_index_cold gives NODE_SYNCING where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                           lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives NODE_INTERNAL_ERROR (for example":                                    lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                              lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives UNKNOWN_ERROR (for example":                                          lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives NODE_INTERNAL_ERROR (for example":                                             lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                       lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives UNKNOWN_ERROR (for example":                                                   lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                      lotusModuleDisabledDifference,
	"FVM jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives NODE_INTERNAL_ERROR (for example":                                      lotusModuleDisabledDifference,
	"FVM jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                lotusModuleDisabledDifference,
	"FVM jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives UNKNOWN_ERROR (for example":                                            lotusModuleDisabledDifference,
	"FVM jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives NODE_INTERNAL_ERROR (for example":                                                 lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                           lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives UNKNOWN_ERROR (for example":                                                       lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.nonce_too_low gives CHAIN_NONCE_TOO_LOW where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                        lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                                    lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives NODE_INTERNAL_ERROR (for example":                                                    lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives UNKNOWN_ERROR (for example":                                                          lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.state_fork_unavailable gives CHAIN_STATE_PRUNED where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                lotusReadErrorDifference,
	"FVM jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives NODE_INTERNAL_ERROR (for example":                                          lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                    lotusMpoolRefusalDifference,
	"FVM jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives UNKNOWN_ERROR (for example":                                                lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                     lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives NODE_INTERNAL_ERROR (for example":                                     lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND where the EVM family gives UNKNOWN_ERROR (for example":                                           lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                               lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives NODE_INTERNAL_ERROR (for example":                               lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                         lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE where the EVM family gives UNKNOWN_ERROR (for example":                                     lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives NODE_INTERNAL_ERROR (for example":                                  lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                            lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE where the EVM family gives UNKNOWN_ERROR (for example":                                        lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.height_index_cold gives NODE_SYNCING where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                          lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives NODE_INTERNAL_ERROR (for example":                                   lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                             lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS where the EVM family gives UNKNOWN_ERROR (for example":                                         lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives NODE_INTERNAL_ERROR (for example":                                            lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                      lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.message_too_big gives CHAIN_TX_TOO_LARGE where the EVM family gives UNKNOWN_ERROR (for example":                                                  lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                     lotusModuleDisabledDifference,
	"FVMT jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives NODE_INTERNAL_ERROR (for example":                                     lotusModuleDisabledDifference,
	"FVMT jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                               lotusModuleDisabledDifference,
	"FVMT jsonrpc: spec row evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED where the EVM family gives UNKNOWN_ERROR (for example":                                           lotusModuleDisabledDifference,
	"FVMT jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives NODE_INTERNAL_ERROR (for example":                                                lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                          lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH where the EVM family gives UNKNOWN_ERROR (for example":                                                      lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.nonce_too_low gives CHAIN_NONCE_TOO_LOW where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                       lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives CHAIN_NONCE_TOO_LOW (for example":                                                   lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives NODE_INTERNAL_ERROR (for example":                                                   lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.null_round gives class C2/invalid where the EVM family gives UNKNOWN_ERROR (for example":                                                         lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.state_fork_unavailable gives CHAIN_STATE_PRUNED where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                               lotusReadErrorDifference,
	"FVMT jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives NODE_INTERNAL_ERROR (for example":                                         lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives NODE_RESOURCE_UNAVAILABLE (for example":                                   lotusMpoolRefusalDifference,
	"FVMT jsonrpc: spec row evm.value_exceeds_supply gives class C2/invalid where the EVM family gives UNKNOWN_ERROR (for example":                                               lotusMpoolRefusalDifference,

	"MULTIVERSX rest: spec row multiversx.tx_invalid_address gives USER_INVALID_ADDRESS where the MultiversX family gives USER_INVALID_REQUEST (for example":             multiversxSendRefusalDifference,
	"MULTIVERSX rest: spec row multiversx.tx_invalid_signature_hex gives USER_INVALID_HEX where the MultiversX family gives USER_INVALID_REQUEST (for example":           multiversxSendRefusalDifference,
	"MULTIVERSX rest: spec row multiversx.tx_malformed_body gives USER_PARSE_ERROR where the MultiversX family gives USER_INVALID_REQUEST (for example":                  multiversxSendRefusalDifference,
	"MULTIVERSX rest: spec row multiversx.tx_missing_chain_id_or_version gives USER_INVALID_PARAMS where the MultiversX family gives USER_INVALID_REQUEST (for example":  multiversxSendRefusalDifference,
	"MULTIVERSXT rest: spec row multiversx.tx_invalid_address gives USER_INVALID_ADDRESS where the MultiversX family gives USER_INVALID_REQUEST (for example":            multiversxSendRefusalDifference,
	"MULTIVERSXT rest: spec row multiversx.tx_invalid_signature_hex gives USER_INVALID_HEX where the MultiversX family gives USER_INVALID_REQUEST (for example":          multiversxSendRefusalDifference,
	"MULTIVERSXT rest: spec row multiversx.tx_malformed_body gives USER_PARSE_ERROR where the MultiversX family gives USER_INVALID_REQUEST (for example":                 multiversxSendRefusalDifference,
	"MULTIVERSXT rest: spec row multiversx.tx_missing_chain_id_or_version gives USER_INVALID_PARAMS where the MultiversX family gives USER_INVALID_REQUEST (for example": multiversxSendRefusalDifference,
}, declaredGroups...)

// blockfrostNotFoundDifference is lava-specs #246's: CARDANO, and CARDANOT through its import, read
// Blockfrost's documented not-found 404 as the data's absence, where the Cardano family reads the bare
// 404 as a node that does not hold the data. The row ships at the shadow stage, so the router's
// verdict changes only when Cardano moves to the reads stage.
const blockfrostNotFoundDifference = "lava-specs #246: Blockfrost's documented not-found 404 is CHAIN_CARDANO_NOT_FOUND " +
	"(C3, not_found), not NODE_DATA_NOT_HELD; the router acts on it from the reads stage on"

// cardanoAllInputsSpentDifference is lava-specs #271's: CARDANO, and CARDANOT through its import, read
// Blockfrost's 400 from POST /tx/submit whose message carries the Conway mempool rule's "All inputs
// are spent" as CHAIN_DOUBLE_SPEND, where the Cardano family reads the 400 as USER_INVALID_REQUEST.
// Neither verdict is retried, and both forward the node's answer. The row is a write row, so the
// router acts on it only at stage all.
const cardanoAllInputsSpentDifference = "lava-specs #271: Blockfrost's 400 saying all inputs are spent is " +
	"CHAIN_DOUBLE_SPEND instead of USER_INVALID_REQUEST; the router acts on it from stage all on"

// tezosInvalidSignatureDifference is lava-specs #272's: TEZOS, and TEZOST through its import, read
// Octez's refusal of an injected operation, "The operation signature is invalid", as
// CHAIN_INVALID_SIGNATURE, which leaves the url blameless. The Tezos family reads the 500 Octez
// answers with as NODE_INTERNAL_ERROR, which counts against the url (EndpointAtFault), and the same
// text under a 400 as USER_INVALID_REQUEST: the row names no status, so the check compares both. The
// injection is a write, sent to every provider at once and never again, so the verdicts differ in
// blame, not in a retry. The row is a write row, so the router acts on it only at stage all.
const tezosInvalidSignatureDifference = "lava-specs #272: Octez's injection refusal for an invalid signature is " +
	"CHAIN_INVALID_SIGNATURE instead of NODE_INTERNAL_ERROR (its 500) or USER_INVALID_REQUEST (a 400); " +
	"the router acts on it from stage all on"

// tezosInvalidSignatureWriteDifference is lava-specs #286's: product ruled Octez's refusal of an
// operation whose signature is invalid a refused write, so the tezos.invalid_signature row gives
// refused_it on TEZOS, and on TEZOST through its import, where no family row gives a write verdict
// (Step 1 moved the family tables as they are). The verdict acts only once TEZOS lists rest in
// write_rows, from stage all on.
const tezosInvalidSignatureWriteDifference = "lava-specs #286: product's refused_it verdict for Octez's invalid-signature refusal; " +
	"it acts only once TEZOS lists rest in write_rows, from stage all on"

// stellarBadSequenceDifference is lava-specs #273's: XLM, and XLMT through its import, read Horizon's
// tx_bad_seq result code in a 400 from POST /transactions as CHAIN_INVALID_SEQUENCE, the verdict
// stellar-rpc's "ERROR txBAD_SEQ" already gets, where the Stellar family reads the 400 as
// USER_INVALID_REQUEST. The check also builds replies that pair the row's code with the family's
// texts, which only rpcInterfaceMessages.CheckStellarResponseError writes, for a stellar-rpc
// sendTransaction reply (TRY_AGAIN_LATER and ERROR); the row's code wins there too, and a Horizon reply
// never carries them. POST /transactions is a write, so the router acts on the row only at stage all.
const stellarBadSequenceDifference = "lava-specs #273: Horizon's tx_bad_seq in a 400 from POST /transactions is " +
	"CHAIN_INVALID_SEQUENCE instead of the Stellar family's verdicts; the router acts on it from stage all on"

// stellarNotFoundDifference is lava-specs #295's: XLM, and XLMT through its import, read Horizon's
// not-found 404 ("Resource Missing") on GET /accounts/{account_id} and
// GET /transactions/{transaction_hash} as the data's absence, where the Stellar family reads the 404
// as a node that does not hold the data. The row is a read row, so the router acts on it only from
// stage reads on; at stage shadow each hit is counted as a read mismatch.
const stellarNotFoundDifference = "lava-specs #295: Horizon's not-found 404 on an account or transaction lookup is " +
	"CHAIN_STELLAR_NOT_FOUND (C3, not_found), not NODE_DATA_NOT_HELD; the router acts on it from the reads stage on"

// bitcoinRESTBroadcastDifference is lava-specs #252's: BTC, and BTCT, BTCT4, BCH and BCHT through their
// imports, read bitcoind's words in a 400 from POST /tx/send (Blockdaemon's Universal API relays the
// node's refusal there) as the verdict their JSON-RPC rows give, where the Bitcoin family reads the 400
// as USER_INVALID_REQUEST. Both verdicts are C2. The rows are writes, so the router acts on them only
// at stage all, and before then each hit counts as a write mismatch. The family check never reads the
// stage: these declarations go stale only when the Bitcoin family table gives the same verdicts, or
// the rows leave lava-specs.
const bitcoinRESTBroadcastDifference = "lava-specs #252: bitcoind's refusal in a 400 from POST /tx/send gets its JSON-RPC rows' " +
	"verdict (C2) instead of USER_INVALID_REQUEST (C2); the router acts on it from stage all on"

// solanaLongTermWordsUnderRequestErrorDifference is lava-specs #329's: SOLANA, and SOLANAT, SOLANAD,
// KOII and KOIIT through their imports, read Solana's -32009 words ("missing in long-term storage")
// under a node's -32700 or -32600 with the verdict the generic row gives that code, as #1019 does.
// Since #956, main names those verdicts NODE_PARSE_ERROR and NODE_REFUSED_REQUEST. lava-specs keeps
// the names the newest release registers, USER_PARSE_ERROR and USER_INVALID_REQUEST, because its CI
// validates rows against that release. These declarations go stale when lava-specs renames the two
// rows, once a release carries #956's names.
const solanaLongTermWordsUnderRequestErrorDifference = "lava-specs #329: Solana's -32009 words under a node's -32700 or -32600 " +
	"keep the names the newest release gives the generic verdicts (USER_PARSE_ERROR, USER_INVALID_REQUEST); " +
	"main names them NODE_PARSE_ERROR and NODE_REFUSED_REQUEST since #956"

// polkadotAuthorRefusalDifference is lava-specs #258's: POLKADOTASSETHUB, and POLKADOTASSETHUBP and
// POLKADOTASSETHUBT through their imports, read polkadot-sdk's author RPC refusals to
// author_submitExtrinsic and author_submitAndWatchExtrinsic with the verdicts polkadot-sdk's sources
// document. The Substrate family has no row for these replies, so it reads them as NODE_INTERNAL_ERROR
// or UNKNOWN_ERROR. Both methods are writes, so the router acts on the rows only at stage all. The
// family check never reads the stage: these declarations go stale only when the Substrate family table
// gives the same verdicts, or the rows leave lava-specs.
const polkadotAuthorRefusalDifference = "lava-specs #258: polkadot-sdk's author RPC refusal to a submitted extrinsic " +
	"gets the verdict polkadot-sdk documents instead of the Substrate family's fallback; the router acts on it from stage all on"

// sidecarSubmitDifference is lava-specs #258's, for the same three chains: Substrate API Sidecar's
// errors from POST /transaction and POST /rc/transaction (it can't parse the extrinsic, or the node
// refused it) get the verdicts the Sidecar's source documents, where the Substrate family reads the
// reply as USER_INVALID_REQUEST or NODE_INTERNAL_ERROR. The routes are writes, so the router acts on
// the rows only at stage all; the declarations go stale as polkadotAuthorRefusalDifference's do.
const sidecarSubmitDifference = "lava-specs #258: Substrate API Sidecar's error from POST /transaction gets the verdict " +
	"its source documents instead of the Substrate family's; the router acts on it from stage all on"

// lotusReadErrorDifference is lava-specs #241's: FVM, and FVMT through its import, read five Lotus
// v1.39.1 errors on reads with the verdicts Lotus's source gives them: a null round
// (CHAIN_EVM_NULL_ROUND, C2/invalid, code 12), receipts whose events the chain indexer has not caught
// up on (CHAIN_DATA_NOT_AVAILABLE), a height index still behind (NODE_SYNCING, code -32002), an
// explicit call on a state-migration epoch (CHAIN_STATE_PRUNED, code -32002) and an actor that doesn't
// exist (CHAIN_ACCOUNT_NOT_FOUND, code 11). The EVM family has no row for Lotus's words, so it reads
// these replies by their status or code: UNKNOWN_ERROR, NODE_INTERNAL_ERROR at a 500, and
// NODE_RESOURCE_UNAVAILABLE under -32002. Its CHAIN_NONCE_TOO_LOW is for a reply the check builds with
// Lotus's "message nonce too low" after the row's words, which no Lotus reply carries. The rows act on
// reads, from stage reads on.
const lotusReadErrorDifference = "lava-specs #241: Lotus's read errors get the verdicts its source gives them " +
	"instead of the EVM family's fallback; the router acts on them from the reads stage on"

// lotusModuleDisabledDifference is lava-specs #241's, for the same two chains: a Lotus node with its Eth
// RPC or its chain indexer turned off answers eth_getTransactionReceipt, eth_getLogs,
// eth_getBlockReceipts, eth_call and eth_sendRawTransaction, under both names, with "module disabled,
// enable with Fevm.EnableEthRPC", which the row reads as NODE_METHOD_NOT_SUPPORTED. The EVM family
// reads the reply by its status or code, as for lotusReadErrorDifference. The row acts on the reads
// from stage reads on, and on eth_sendRawTransaction, a write, only at stage all.
const lotusModuleDisabledDifference = "lava-specs #241: a Lotus node with its Eth RPC turned off is NODE_METHOD_NOT_SUPPORTED " +
	"instead of the EVM family's fallback; the router acts on it from the reads stage on, and on a write from stage all on"

// lotusMpoolRefusalDifference is lava-specs #241's, for the same two chains: Lotus's message pool refuses
// a pushed message (Filecoin.MpoolBatchPush and eth_sendRawTransaction, under both names) whose nonce is
// too low or leaves a gap, whose funds don't cover it, whose fee cap is below the base fee, which is too
// large, or which sends more FIL than will ever exist (CHAIN_EVM_VALUE_EXCEEDS_SUPPLY, C2/invalid), and
// the rows give each refusal the verdict Lotus's source gives it. The EVM family reads Lotus's words by
// status or code, as for lotusReadErrorDifference; only "message nonce too low" is one its own nonce row
// reads, the same way, except under -32002. The pushes are writes, so the router acts on the rows only
// at stage all.
const lotusMpoolRefusalDifference = "lava-specs #241: Lotus's message pool refusal of a pushed message gets the verdict " +
	"its source gives it instead of the EVM family's fallback; the router acts on it from stage all on"

// multiversxSendRefusalDifference is lava-specs #343's: MULTIVERSX, and MULTIVERSXT through its import,
// read the MultiversX gateway's 400 refusals of POST /transaction/send by what they refuse, where the
// MultiversX family reads any 400 as USER_INVALID_REQUEST. The refusals are mx-chain-proxy-go's field
// checks: a body that doesn't decode is USER_PARSE_ERROR, a bad sender, receiver or guardian address
// USER_INVALID_ADDRESS, a signature that isn't hex USER_INVALID_HEX, and a missing chainID or version
// USER_INVALID_PARAMS. Each row pins the gateway's 400, so the check builds no other status for it.
// POST /transaction/send is a write, so the router acts on the rows only at stage all.
const multiversxSendRefusalDifference = "lava-specs #343: the MultiversX gateway's 400 refusal of a send gets the verdict " +
	"naming what it refused instead of USER_INVALID_REQUEST; the router acts on it from stage all on"

// celestiaDecodeRefusalRowLines are the differences lava-specs #347's row,
// celestia.rest_broadcast_tx_decode_refused, makes on CELESTIA and on each chain that imports it. The
// row reads the gRPC-gateway's 500 for a broadcast whose bytes do not decode ("codespace sdk code 2:
// tx parse error", at the start of the message) on POST /cosmos/tx/v1beta1/txs only, as
// CHAIN_TX_REJECTED. The family table has no row for that 500: the router reads it in the REST reader
// for a broadcast write (CosmosGatewayTxDecodeRefusalMessage, MAG-6471), which this check doesn't
// run. So the family gives the 500 its status's NODE_INTERNAL_ERROR, and where the check pairs the
// row's text with a substring row's words, that row's verdict. The row comes first in CELESTIA's
// list for that reason: the decoder's error after the anchor can quote what the caller sent.
var celestiaDecodeRefusalRowLines = map[string]string{
	" rest: spec row celestia.rest_broadcast_tx_decode_refused gives CHAIN_TX_REJECTED where the CosmosSDK family gives CHAIN_ACCOUNT_NOT_FOUND (for example": celestiaDecodeRefusalDifference,
	" rest: spec row celestia.rest_broadcast_tx_decode_refused gives CHAIN_TX_REJECTED where the CosmosSDK family gives CHAIN_INSUFFICIENT_FEE (for example":  celestiaDecodeRefusalDifference,
	" rest: spec row celestia.rest_broadcast_tx_decode_refused gives CHAIN_TX_REJECTED where the CosmosSDK family gives CHAIN_INVALID_SEQUENCE (for example":  celestiaDecodeRefusalDifference,
	" rest: spec row celestia.rest_broadcast_tx_decode_refused gives CHAIN_TX_REJECTED where the CosmosSDK family gives NODE_INTERNAL_ERROR (for example":     celestiaDecodeRefusalDifference,
	": row celestia.rest_broadcast_tx_decode_refused gives a write verdict (refused_it); the CosmosSDK family's rows give none":                               celestiaDecodeRefusalWriteDifference,
}

// celestiaDecodeRefusalDifference is the verdict lava-specs #347's row gives Celestia's broadcast 500.
// The row is a write row, so the router acts on it only at stage all.
const celestiaDecodeRefusalDifference = "lava-specs #347: the gateway's 500 for a Celestia broadcast whose bytes do not decode is " +
	"CHAIN_TX_REJECTED, the verdict the REST reader already gives it; the router acts on it from stage all on"

// celestiaDecodeRefusalWriteDifference is the write verdict lava-specs #347's row gives, refused_it,
// where no family row gives one (Step 1 moved the family tables as they are). It acts only once
// CELESTIA lists rest in write_rows, from stage all on.
const celestiaDecodeRefusalWriteDifference = "lava-specs #347: refused_it for the broadcast's decode refusal; " +
	"it acts only once CELESTIA lists rest in write_rows, from stage all on"

// declaredGroup declares the same lines on each of its chains: each line, after a chain's name, is a
// declaredDifferences key, with its reason. It is for the rows a root's section gives every chain
// that imports it, where one lava-specs change makes the same differences on each. A chain that
// starts to read the rows still fails until it is listed, and a listed chain that stops goes stale,
// as with any key.
type declaredGroup struct {
	chains []string
	lines  map[string]string
}

// declaredGroups are the groups declaredDifferences joins.
var declaredGroups = []declaredGroup{
	{chains: eth1EVMChains, lines: eth1DecisionRowLines(ChainFamilyEVM)},
	{chains: eth1CosmosSDKChains, lines: eth1DecisionRowLines(ChainFamilyCosmosSDK)},
	{chains: []string{"FVM", "FVMT"}, lines: lotusRowsPairedWithETH1Lines()},
	{chains: []string{"CELESTIA", "CELESTIATA", "CELESTIATM"}, lines: celestiaDecodeRefusalRowLines},
}

// withDeclaredGroups adds each group's keys to declared. A key declared twice panics, so a group never
// replaces a reason unseen.
func withDeclaredGroups(declared map[string]string, groups ...declaredGroup) map[string]string {
	for _, group := range groups {
		for _, chain := range group.chains {
			for line, reason := range group.lines {
				key := chain + line
				if _, twice := declared[key]; twice {
					panic("the family check declares " + key + " twice")
				}
				declared[key] = reason
			}
		}
	}
	return declared
}

// eth1DecisionRows are lava-specs #309's rows for MAG-5268's decisions 2, 4, 6 and 7, in ETH1's
// section, with the verdict each gives as the check writes it. Every chain that imports ETH1 reads
// them. No family row reads their words, so on main a node's -32000 reply carrying them is unknown
// under a 200 (UNKNOWN_ERROR) and takes its status's verdict under a 500 (NODE_INTERNAL_ERROR): each
// row gives a chain two differences. The decision 2 rows also give a write verdict, refused_it, which
// no family row gives. Decision 3's row, geth.request_timed_out, gives the verdict main's -32002 row
// gives, so it makes no difference.
var eth1DecisionRows = []struct{ id, verdict, write, reason string }{
	{"geth.tx_fee_cap", "CHAIN_TX_REJECTED", "refused_it", eth1RefusedBeforePoolDifference},
	{"geth.unprotected_transaction", "CHAIN_TX_REJECTED", "refused_it", eth1RefusedBeforePoolDifference},
	{"geth.gas_tip_below_minimum", "CHAIN_TX_UNDERPRICED", "refused_it", eth1RefusedBeforePoolDifference},
	{"geth.floor_data_gas_minimum_needed", "CHAIN_GAS_TOO_LOW", "", eth1OtherNodesWordsDifference},
	{"geth.set_code_tx_without_authorization", "CHAIN_TX_REJECTED", "", eth1OtherNodesWordsDifference},
	{"erigon.invalid_chain_id", "CHAIN_INVALID_SIGNATURE", "", eth1OtherNodesWordsDifference},
	{"geth.transaction_type_not_supported", "class C3/version", "", eth1VersionOrForkDifference},
	{"geth.unsupported_blob_tx_version", "class C3/version", "", eth1VersionOrForkDifference},
	{"geth.blob_sidecar_conversion_failed", "class C3/version", "", eth1VersionOrForkDifference},
	{"geth.unexpected_sidecar_version", "class C3/version", "", eth1VersionOrForkDifference},
	{"erigon.blob_sidecar_conversion_failed", "class C3/version", "", eth1VersionOrForkDifference},
	{"geth.blob_proof_count", "CHAIN_TX_REJECTED", "", eth1VersionOrForkDifference},
	{"geth.account_limit_exceeded", "class C3/limit", "", eth1PoolOrLoadDifference},
	{"geth.address_already_reserved", "class C3/limit", "", eth1PoolOrLoadDifference},
	{"geth.conversion_queue_overloaded", "class C3/limit", "", eth1PoolOrLoadDifference},
}

// eth1DecisionRowLines are the lines eth1DecisionRows give a chain of family that reads them, after
// the chain's name.
func eth1DecisionRowLines(family ChainFamily) map[string]string {
	lines := map[string]string{}
	for _, row := range eth1DecisionRows {
		for _, familyVerdict := range []string{"UNKNOWN_ERROR", "NODE_INTERNAL_ERROR"} {
			line := fmt.Sprintf(" jsonrpc: spec row %s gives %s where the %s family gives %s (for example", row.id, row.verdict, family, familyVerdict)
			lines[line] = row.reason
		}
		if row.write != "" {
			line := fmt.Sprintf(": row %s gives a write verdict (%s); the %s family's rows give none", row.id, row.write, family)
			lines[line] = eth1RefusedItDifference
		}
	}
	return lines
}

// eth1EVMChains are the EVM family's chains that read ETH1's rows (lava-specs #309): ETH1 and the
// chains that import it, FVM and FVMT among them.
var eth1EVMChains = []string{
	"0G", "0GT", "ABCORE", "ABCORET", "ALFAJORES", "ARBITRUM", "ARBITRUMN", "ARBITRUMS", "ARC",
	"ARCT", "ASTAR", "ASTART", "AVALANCHEC", "AVALANCHECT", "AVAX", "AVAXT", "BASE", "BASES",
	"BERA", "BERAB", "BERAT2", "BNC", "BOB", "BOBT", "BSC", "BSCT", "CELO", "CELOS", "CODEX",
	"CODEXT", "CONFLUX", "CONFLUXT", "CRONOS", "CRONOST", "EOS", "EOST", "ETC", "ETCT", "ETH1",
	"ETHEREUMPOW", "ETHEREUMPOWT", "ETHERLINK", "ETHERLINKT", "FLARE", "FLARET", "FLOW", "FLOWT",
	"FTM250", "FTM4002", "FUSE", "FVM", "FVMT", "GENSYN", "GENSYNT", "GNOSIS", "GNOSIST", "HEDERA",
	"HEDERAT", "HOD1", "HOL1", "INK", "INKT", "KAKAROTT", "KATANA", "KATANAT", "LINEA", "LINEAT",
	"MANTAPACIFIC", "MANTAPACIFICT", "MANTLE", "MANTLET", "MEGAETH", "MEGAETHT", "MONAD", "MONADT",
	"MOONBEAM", "MOONBEAMT", "MOONRIVER", "NEOX", "NEOXT", "OASIS", "OASIST", "OKB", "OKBT",
	"OPTM", "OPTMS", "PEAQ", "PEAQT", "PHAROS", "PHAROST", "PLASMA", "PLASMAT", "PLUME", "PLUMET",
	"POLYGON", "POLYGONA", "RACE", "RACET", "ROBINHOOD", "ROBINHOODT", "SCROLL", "SCROLLS", "SDN",
	"SEP1", "SHAPE", "SHAPET", "SONGBIRD", "SONGBIRDT", "SONIC", "SONICB", "SONICT", "SPARK",
	"STORY", "STORYT", "TEMPO", "TEMPOT", "UNICHAIN", "UNICHAINT", "WEMIX", "WEMIXT", "WORLDCHAIN",
	"WORLDCHAINS", "XDC", "XDCT", "ZKSYNC", "ZKSYNCSP",
}

// eth1CosmosSDKChains are the Cosmos SDK family's chains that import ETH1 and serve EVM JSON-RPC.
// Main reads their replies with the EVM node software's rows too (ChainScopeOf), so ETH1's rows give
// them the differences they give the EVM family's chains, under their own family's name.
var eth1CosmosSDKChains = []string{"EVMOS", "EVMOST", "INJECTIVE", "INJECTIVET", "SEI", "SEIT", "TSC", "TSCT"}

// lotusRowsPairedWithETH1 are, for each of FVM's Lotus rows (lava-specs #241) with its verdict, the
// verdicts the EVM family gives a reply the check builds by joining the row's words with an ETH1
// row's (lava-specs #309). FVM reads its own rows ahead of the ones it imports (PRD §2.5), so its
// Lotus row decides that reply, where the EVM family reads the ETH1 row's words.
var lotusRowsPairedWithETH1 = map[string][]string{
	"evm.account_not_found gives CHAIN_ACCOUNT_NOT_FOUND": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
		"CHAIN_NONCE_TOO_HIGH", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
		"CHAIN_TX_UNDERPRICED",
	},
	"evm.event_index_incomplete gives CHAIN_DATA_NOT_AVAILABLE": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
		"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
	"evm.gas_fee_cap_too_low gives CHAIN_MAX_FEE_BELOW_BASE": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MEMPOOL_FULL",
		"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
	"evm.insufficient_funds gives CHAIN_INSUFFICIENT_FUNDS": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
		"CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
	"evm.message_too_big gives CHAIN_TX_TOO_LARGE": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
		"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_UNDERPRICED",
	},
	"evm.module_disabled gives NODE_METHOD_NOT_SUPPORTED": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
		"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
	"evm.nonce_gap gives CHAIN_NONCE_TOO_HIGH": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
		"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
	"evm.nonce_too_low gives CHAIN_NONCE_TOO_LOW": {
		"CHAIN_EXECUTION_REVERTED",
	},
	"evm.null_round gives class C2/invalid": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_MAX_FEE_BELOW_BASE", "CHAIN_MEMPOOL_FULL",
		"CHAIN_NONCE_TOO_HIGH", "CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE",
		"CHAIN_TX_UNDERPRICED",
	},
	"evm.value_exceeds_supply gives class C2/invalid": {
		"CHAIN_EXECUTION_REVERTED", "CHAIN_GAS_LIMIT_EXCEEDED", "CHAIN_GAS_TOO_LOW",
		"CHAIN_INSUFFICIENT_FUNDS", "CHAIN_INVALID_SIGNATURE", "CHAIN_MAX_FEE_BELOW_BASE",
		"CHAIN_MEMPOOL_FULL", "CHAIN_NONCE_TOO_HIGH", "CHAIN_NONCE_TOO_LOW", "CHAIN_TX_REJECTED",
		"CHAIN_TX_REPLACEMENT_UNDERPRICED", "CHAIN_TX_TOO_LARGE", "CHAIN_TX_UNDERPRICED",
	},
}

// lotusRowsPairedWithETH1Lines are lotusRowsPairedWithETH1's lines, after the chain's name.
func lotusRowsPairedWithETH1Lines() map[string]string {
	lines := map[string]string{}
	for row, familyVerdicts := range lotusRowsPairedWithETH1 {
		for _, familyVerdict := range familyVerdicts {
			lines[fmt.Sprintf(" jsonrpc: spec row %s where the EVM family gives %s (for example", row, familyVerdict)] = lotusPairedWithETH1Difference
		}
	}
	return lines
}

// The reasons for lava-specs #309's differences. A row acts only in a router whose spec sources are
// all pinned to a lava-specs commit carrying it (PRD §5.4): on a read's reply from the reads stage
// on, and on a write's only at stage all.
const (
	eth1RefusedBeforePoolDifference = "lava-specs #309, MAG-5268 decision 2: every EVM node refuses this send before its " +
		"pool, on eth_sendRawTransaction, eth_sendRawTransactionSync and eth_sendTransaction alone; the router acts on it at stage all"
	eth1RefusedItDifference = "lava-specs #309, MAG-5268 decision 2: a send every EVM node refuses before its pool never ran " +
		"(refused_it); the router acts on it at stage all"
	eth1OtherNodesWordsDifference = "lava-specs #309, MAG-5268 decision 4: another EVM node software's words for a refusal ETH1 " +
		"already reads get that refusal's verdict; the router acts on them from the reads stage on, and on a write at stage all"
	eth1VersionOrForkDifference = "lava-specs #309, MAG-5268 decision 6: this node's version or fork can't take the transaction " +
		"(C3, version), and a malformed version-1 blob sidecar is CHAIN_TX_REJECTED; the router acts on them from the reads " +
		"stage on, and on a write at stage all"
	eth1PoolOrLoadDifference = "lava-specs #309, MAG-5268 decision 7: this node's pool or load turned the transaction away " +
		"(C3, limit); the router acts on them from the reads stage on, and on a write at stage all"
	lotusPairedWithETH1Difference = "lava-specs #241 and #309: on a reply carrying a Lotus row's words and an ETH1 row's, FVM's " +
		"own Lotus row reads first and decides, where the EVM family reads the ETH1 row's words"
)

// applyDeclaredDifferences drops the differences a declaration covers, and returns the declarations
// that covered none.
func applyDeclaredDifferences(differences []string, declared map[string]string) (remaining, stale []string) {
	used := map[string]bool{}
	for _, difference := range differences {
		covered := false
		for prefix := range declared {
			if strings.HasPrefix(difference, prefix) {
				used[prefix], covered = true, true
			}
		}
		if !covered {
			remaining = append(remaining, difference)
		}
	}
	for _, prefix := range slices.Sorted(maps.Keys(declared)) {
		if !used[prefix] {
			stale = append(stale, prefix)
		}
	}
	return remaining, stale
}

// effectivePolicy is what a chain's spec gives it after PRD §2.5, from the resolver the router and
// the validator share (spectypes.ResolveErrors), or why it runs on the router's own rules instead.
type effectivePolicy struct {
	rows   []*spectypes.ErrorRow
	shapes []*spectypes.ErrorShape
	// writeRows is the chain's own write_rows, which is never inherited (§2.1).
	writeRows []string
	// fallback says why the chain runs on the router's own rules (§2.1, §5.6): its section, or one
	// it inherits from, can't be a policy. Empty when it doesn't.
	fallback string
	// graphErrors are §2.5's, the chain's own merge's: what the router refuses to resolve.
	graphErrors []string
}

func resolveEffectivePolicy(index string, catalog map[string]spectypes.Spec) effectivePolicy {
	section := spectypes.ResolveErrors(catalog, index)
	var policy effectivePolicy
	for _, graphError := range section.GraphErrors() {
		policy.graphErrors = append(policy.graphErrors, graphError.String())
	}
	if policy.fallback = unusableReason(catalog, index, section); policy.fallback != "" {
		return policy
	}
	if section != nil {
		policy.rows, policy.shapes, policy.writeRows = section.Rows, section.Shapes, section.WriteRows
	}
	return policy
}

// unusableReason is why index's effective section can't be a policy because of a section the router
// can't read or resolve, one it inherits from or its own unreadable one, "" when none: the import a
// failure comes through is followed to the spec whose own section fails.
func unusableReason(catalog map[string]spectypes.Spec, index string, section *spectypes.ErrorsSection) string {
	for depth := 0; section != nil && depth <= len(catalog); depth++ {
		if !section.Readable() {
			if decodeErr := section.DecodeError(); decodeErr != nil {
				return fmt.Sprintf("%s's errors section can't be read: %v", index, decodeErr)
			}
			return fmt.Sprintf("%s's errors section can't be read (schema_version %d)", index, section.SchemaVersion)
		}
		failed := section.FailedImport()
		if failed == "" {
			// The chain's own graph errors are reported beside its rows; an import's put it on the
			// router's own rules (spectypes.MergeErrorsSections).
			if graphErrors := section.GraphErrors(); depth > 0 && len(graphErrors) > 0 {
				return fmt.Sprintf("%s's rows can't be resolved: %s", index, graphErrors[0])
			}
			return ""
		}
		index, section = failed, spectypes.ResolveErrors(catalog, failed)
	}
	return ""
}

// probeContext is what a reply is compared under besides its record: the request's method and
// whether it is a write, and the status the reply carried.
type probeContext struct {
	method   string
	isWrite  bool
	status   int
	grpcCode int
}

func (c probeContext) String() string {
	scope := "read"
	if c.isWrite {
		scope = "write"
	}
	return fmt.Sprintf("%s %s, status %d", scope, c.method, c.status)
}

const familyCheckMethod = "family_check_probe"

// interfaceStatuses are the statuses a reply on apiInterface is probed under: a success and a
// failure the interface answers with (gRPC: UNKNOWN and INTERNAL).
func interfaceStatuses(apiInterface string) [][2]int {
	switch apiInterface {
	case spectypes.APIInterfaceGrpc:
		return [][2]int{{2, 2}, {13, 13}}
	case spectypes.APIInterfaceRest:
		return [][2]int{{400, 0}, {500, 0}}
	case spectypes.APIInterfaceGraphQL:
		return [][2]int{{200, 0}}
	default:
		return [][2]int{{200, 0}, {500, 0}}
	}
}

// probeContexts are the contexts a chain's replies on apiInterface are compared under: reads and
// writes, every status of the interface and every status a row names, the generic method and every
// method a row names.
func probeContexts(apiInterface string, rows []*spectypes.ErrorRow) []probeContext {
	statuses := interfaceStatuses(apiInterface)
	methods := []string{familyCheckMethod}
	for _, row := range rows {
		if row.Answer || !row.AppliesToInterface(apiInterface) {
			continue
		}
		for _, method := range row.Methods {
			if !slices.Contains(methods, method) {
				methods = append(methods, method)
			}
		}
		if len(row.Status) > 0 {
			var status any
			if json.Unmarshal(row.Status, &status) == nil {
				switch value := status.(type) {
				case float64:
					grpcCode := 0
					if apiInterface == spectypes.APIInterfaceGrpc {
						grpcCode = 2 // a number on grpc is a gateway's HTTP status (D12)
					}
					statuses = append(statuses, [2]int{int(value), grpcCode})
				case string:
					if code, ok := GRPCStatusCodeNamed(value); ok {
						statuses = append(statuses, [2]int{code, code})
					}
				}
			}
		}
	}
	var contexts []probeContext
	for _, method := range methods {
		for _, isWrite := range []bool{false, true} {
			for _, status := range statuses {
				contexts = append(contexts, probeContext{method: method, isWrite: isWrite, status: status[0], grpcCode: status[1]})
			}
		}
	}
	return contexts
}

// codeReachesRecord reports whether a reply's own code reaches the record on apiInterface (§3.1):
// the JSON-RPC and Tendermint error object's code and GraphQL's extensions.code always; on REST
// and gRPC only through a shape that points at one.
func codeReachesRecord(apiInterface string, shapes []*spectypes.ErrorShape) bool {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceGraphQL:
		return true
	}
	for _, shape := range shapes {
		if shape.Interface == apiInterface && shape.Code != "" {
			return true
		}
	}
	return false
}

// probeInputs are the codes and texts a chain's replies on apiInterface are built from: every
// code and text its rows and its family's rows read, the decided refusal texts and each of them
// before each phrase, and the generic text.
func probeInputs(t *testing.T, family ChainFamily, rows []*spectypes.ErrorRow, apiInterface string, codeReaches bool) (codes []any, texts, detailTexts []string) {
	t.Helper()
	codeKeys := map[string]bool{}
	addCode := func(code any) {
		key := fmt.Sprintf("%T:%v", code, code)
		if !codeKeys[key] {
			codeKeys[key] = true
			codes = append(codes, code)
		}
	}
	textKeys := map[string]bool{}
	addText := func(text string) {
		if !textKeys[text] {
			textKeys[text] = true
			texts = append(texts, text)
		}
	}
	addCode(nil)
	addText("family check probe")
	var phrases []string
	addPhrase := func(text string) {
		for _, variant := range textVariants(text) {
			addText(variant)
		}
		if !slices.Contains(phrases, text) {
			phrases = append(phrases, text)
		}
	}
	for _, row := range rows {
		if row.Answer || !row.AppliesToInterface(apiInterface) {
			continue
		}
		if row.HasCode() && codeReaches {
			addCode(decodeRowCode(t, row))
		}
		for _, text := range rowTexts(t, row) {
			if row.EffectiveField() == spectypes.ErrorRowFieldDetail {
				if !slices.Contains(detailTexts, text) {
					detailTexts = append(detailTexts, text)
				}
				continue
			}
			addPhrase(text)
		}
	}
	for _, mapping := range chainErrorMappings[family] {
		code, mappingTexts, _, ok := mappingInputs(t, mapping)
		if !ok {
			continue // a chain of another family gaining rows: the family row it can't build is not compared here
		}
		if code != nil && codeReaches && apiInterface != spectypes.APIInterfaceGraphQL {
			addCode(json.Number(strconv.Itoa(*code)))
		}
		for _, text := range mappingTexts {
			if RouterOwnedFamilyRow(family, mapping) {
				addText(text)
				continue
			}
			addPhrase(text)
		}
	}
	// Two phrases in one message, both orders: a phrase row moved ahead of another changes the
	// verdict of a message that carries both.
	for _, first := range phrases {
		for _, second := range phrases {
			if first != second {
				addText(first + ": " + second)
			}
		}
	}
	if family == ChainFamilyCosmosSDK {
		for _, refusal := range cosmosTxRefusalRows {
			_, refusalTexts, _, _ := mappingInputs(t, refusal)
			for _, refusalText := range refusalTexts {
				for _, phrase := range phrases {
					addText(refusalText + ": " + phrase)
				}
			}
		}
	}
	return codes, texts, detailTexts
}

// textVariants are the ways a node's message carries text: on its own, first with detail after it
// (XRPL writes "lgrNotFound: ledgerNotFound"), and after other words. A row anchored where the
// family's isn't, or the other way round, reads one of them differently.
func textVariants(text string) []string {
	return []string{text, text + ": family check detail", "family check context: " + text}
}

func decodeRowCode(t *testing.T, row *spectypes.ErrorRow) any {
	t.Helper()
	var code any
	decoder := json.NewDecoder(strings.NewReader(string(row.Code)))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&code), "row %s: code %s", row.ID, row.Code)
	return code
}

// rowTexts are texts row's contains or regex matches; none for a row that matches no text.
func rowTexts(t *testing.T, row *spectypes.ErrorRow) []string {
	t.Helper()
	switch {
	case row.Contains != "":
		return []string{row.Contains}
	case row.Regex != "":
		return regexSamples(t, row.Regex)
	}
	return nil
}

// mappingInputs are the code and texts a family row reads, and the REST statuses it needs; ok is
// false for a row shape the check can't build a reply for.
func mappingInputs(t *testing.T, mapping errorMapping) (code *int, texts []string, statuses []int, ok bool) {
	t.Helper()
	switch matcher := mapping.Matcher.(type) {
	case codeEqualsMatcher:
		return &matcher.code, nil, nil, true
	case codeAndMessageMatcher:
		return &matcher.code, []string{matcher.substring}, nil, true
	case codeAndMessageRegexMatcher:
		return &matcher.code, regexSamples(t, matcher.re.String()), nil, true
	case messageContainsMatcher:
		return nil, []string{matcher.substring}, nil, true
	case messageRegexMatcher:
		return nil, regexSamples(t, matcher.re.String()), nil, true
	case underUnlistedServerStatus:
		// A chain's own error under a REST 5xx no status row names (507, Aptos's mempool_is_full).
		code, texts, _, ok := mappingInputs(t, errorMapping{Matcher: matcher.ErrorMatcher, RouterError: mapping.RouterError})
		return code, texts, []int{507}, ok
	default:
		return nil, nil, nil, false
	}
}

// verdictKey is what the comparison holds equal: the verdict and, on a write, whether the copy
// was read as landed (§3.2 step 2).
func verdictKey(verdict Verdict) string {
	if verdict.TookIt {
		return verdictName(verdict) + " (took it)"
	}
	return verdictName(verdict)
}

// probeRecord is an error reply on apiInterface with code and text, under the context's status.
func probeRecord(apiInterface string, code any, text string, context probeContext) ErrorRecord {
	record := ErrorRecord{Interface: apiInterface, Code: code, Text: text, Status: context.status}
	if apiInterface == spectypes.APIInterfaceGrpc {
		record.GRPCCode = context.grpcCode
	}
	return record
}

// familyRowDifferences compares, for every enabled spec and every interface it serves, the verdicts
// its effective policy gives with the verdicts its family's rows on main give. It returns one line
// per difference, sorted. Disabled specs are left out: no router serves them (Appendix B's five
// disabled Cosmos roots). A chain whose section, or a parent's, can't be read runs on the router's
// own rules with none of its rows compared, which is a difference itself.
//
// Chains that read the same rows in the same family get the same verdicts on an interface, and most
// chains read only rows they inherit: every chain that imports ETH1 reads ETH1's. So each distinct
// comparison runs once (comparisonKey), and every chain that makes it gets its lines under its own
// name, the same lines as when each chain ran its own.
func familyRowDifferences(t *testing.T, catalog map[string]spectypes.Spec) []string {
	t.Helper()
	differences, unfinished := familyRowDifferencesBefore(t, catalog, time.Time{}, runtime.GOMAXPROCS(0))
	require.Zero(t, unfinished, "the family check has no time limit here, so it compares every cell")
	return differences
}

// familyRowDifferencesBefore is familyRowDifferences with a time limit: it starts no comparison cell
// (comparisonCell) at or after stopAt, and returns the lines the cells it ran found with the number
// of cells it left. A zero stopAt has no limit. The cells run on workers goroutines, and each line is
// the one a run on one goroutine writes: cells merge in the order that run builds their replies.
func familyRowDifferencesBefore(t *testing.T, catalog map[string]spectypes.Spec, stopAt time.Time, workers int) (differences []string, unfinished int) {
	t.Helper()
	// One line per chain, interface and row, with the first reply that showed it.
	lines := map[string]string{}
	noteKeyed := func(key, format string, args ...any) {
		if _, seen := lines[key]; !seen {
			lines[key] = fmt.Sprintf(format, args...)
		}
	}
	note := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		noteKeyed(line, "%s", line)
	}

	type chainPair struct{ index, key string }
	var chainPairs []chainPair
	var keys []string
	cellsByKey := map[string][]comparisonCell{}
	for _, index := range slices.Sorted(maps.Keys(catalog)) {
		if !catalog[index].Enabled {
			continue
		}
		family, hasFamily := resolveChainFamily(index, catalog, map[string]bool{})
		if !hasFamily {
			family = ChainFamilyUnknown
		}
		resolved := resolveEffectivePolicy(index, catalog)
		for _, graphError := range resolved.graphErrors {
			note("%s: PRD §2.5 graph error: %s", index, graphError)
		}
		if resolved.fallback != "" {
			// §2.1: CI keeps every section readable. A section the router drops puts the chain, and
			// every chain importing it, on the router's own rules, with its rows compared nowhere.
			note("%s: runs on the router's own rules, so its rows are not compared: %s", index, resolved.fallback)
			continue
		}
		checked := slices.Contains(SpecRowFamilies, family)
		if len(resolved.rows) == 0 && !checked {
			continue
		}
		expanded, err := speckeeper.ExpandSpecWithDependencies(catalog, index)
		if err != nil {
			note("%s: does not expand, so it was not compared: %v", index, err)
			continue
		}
		for _, row := range resolved.rows {
			if row.Answer {
				note("%s: answer row %s has no counterpart in the %s family's rows on main", index, row.ID, family)
			}
			if row.Write != "" {
				note("%s: row %s gives a write verdict (%s); the %s family's rows give none (PRD §7 Step 1)", index, row.ID, row.Write, family)
			}
		}
		if len(resolved.writeRows) > 0 {
			note("%s: sets write_rows %v; the %s family has no write rows (PRD §7 Step 1)", index, resolved.writeRows, family)
		}
		policy := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: resolved.rows, Shapes: resolved.shapes, WriteRows: resolved.writeRows}
		// The chain's scope as ChainScopeOf gives it once the router registers the expanded spec: a
		// Cosmos SDK chain that serves EVM JSON-RPC, such as EVMOS, reads the EVM node software's rows
		// on main, so its rows are compared with those, not with its family's alone.
		scope := FamilyScope(family)
		scope.ServesEVMJSONRPC = scope.ServesEVMJSONRPC || servesEVMJSONRPC(*expanded)
		for _, apiInterface := range servedInterfaces(expanded) {
			key := comparisonKey(scope, apiInterface, policy)
			if _, built := cellsByKey[key]; !built {
				cellsByKey[key] = comparisonCells(t, scope, apiInterface, policy)
				keys = append(keys, key)
			}
			chainPairs = append(chainPairs, chainPair{index: index, key: key})
		}
	}

	var cells []comparisonCell
	for _, key := range keys {
		cells = append(cells, cellsByKey[key]...)
	}
	results := runComparisonCells(cells, stopAt, workers)

	// Each comparison's lines, merged in its cells' order, keep the first reply that showed each.
	compared := map[string]map[string]string{}
	replies, next := 0, 0
	for _, key := range keys {
		found := map[string]string{}
		for range cellsByKey[key] {
			result := results[next]
			next++
			if !result.ran {
				unfinished++
				continue
			}
			replies += result.replies
			for _, finding := range result.findings {
				if _, seen := found[finding.key]; !seen {
					found[finding.key] = finding.line
				}
			}
		}
		compared[key] = found
	}
	t.Logf("family check: %d chain-interface pairs, %d distinct comparisons, %d cells, %d replies compared on %d workers",
		len(chainPairs), len(keys), len(cells), replies, workers)
	for _, pair := range chainPairs {
		for suffix, line := range compared[pair.key] {
			noteKeyed(pair.index+"|"+suffix, "%s %s", pair.index, line)
		}
	}
	return slices.Sorted(maps.Values(lines)), unfinished
}

// comparisonKey names what comparisonCells read: the scope, the interface, and the policy's rows,
// shapes and write_rows. Rows and shapes count by identity. A chain reads the very rows its imports
// decoded (spectypes.MergeErrorsSections keeps them), so the chains that read one parent's rows share
// a key, and a chain with a row of its own, another set of parents, or another scope has a key of
// its own.
func comparisonKey(scope ChainScope, apiInterface string, policy *spectypes.ErrorsSection) string {
	var key strings.Builder
	fmt.Fprintf(&key, "%s|evm-jsonrpc=%t|%s|%q", scope.Family, scope.ServesEVMJSONRPC, apiInterface, policy.WriteRows)
	for _, row := range policy.Rows {
		fmt.Fprintf(&key, "|row %p", row)
	}
	for _, shape := range policy.Shapes {
		fmt.Fprintf(&key, "|shape %p", shape)
	}
	return key.String()
}

// comparisonFinding is one difference a cell found: its key within the comparison, and its line
// without the chain, whose name familyRowDifferences puts in front.
type comparisonFinding struct{ key, line string }

// comparisonCell compares a part of one comparison's replies: one context and one code, a context's
// GraphQL paths, or one family row under every context. It touches no *testing.T, so cells run on
// any goroutine, and it returns its findings in the order it built the replies, the first per key.
type comparisonCell func() (findings []comparisonFinding, replies int)

// comparisonCellResult is what a cell returned; ran is false for a cell the time limit left.
type comparisonCellResult struct {
	findings []comparisonFinding
	replies  int
	ran      bool
}

// runComparisonCells runs cells on workers goroutines and returns their results in their order. No
// cell starts at or after stopAt, unless stopAt is zero.
func runComparisonCells(cells []comparisonCell, stopAt time.Time, workers int) []comparisonCellResult {
	results := make([]comparisonCellResult, len(cells))
	var next atomic.Int64
	var running sync.WaitGroup
	for range min(workers, len(cells)) {
		running.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= len(cells) || (!stopAt.IsZero() && !time.Now().Before(stopAt)) {
					return
				}
				findings, replies := cells[i]()
				results[i] = comparisonCellResult{findings: findings, replies: replies, ran: true}
			}
		})
	}
	running.Wait()
	return results
}

// comparisonCells are the cells that compare, on apiInterface, every reply the check builds for
// policy's rows with the verdict main gives it in scope: the family's rows, and the EVM node
// software's rows where the chain serves EVM JSON-RPC. Run in order, their findings are the lines a
// comparison on one goroutine writes, keyed and worded without the chain.
func comparisonCells(t *testing.T, scope ChainScope, apiInterface string, policy *spectypes.ErrorsSection) []comparisonCell {
	t.Helper()
	family := scope.Family
	reaches := codeReachesRecord(apiInterface, policy.Shapes)
	contexts := probeContexts(apiInterface, policy.Rows)
	if apiInterface == spectypes.APIInterfaceRest {
		contexts = append(contexts, familyStatusContexts(t, family)...)
	}

	// Every reply: the same verdict with the chain's rows as with its family's.
	codes, texts, detailTexts := probeInputs(t, family, policy.Rows, apiInterface, reaches)
	details := make([]json.RawMessage, 0, len(detailTexts))
	for _, detail := range detailTexts {
		encoded, err := json.Marshal(detail)
		require.NoError(t, err)
		details = append(details, encoded)
	}
	// newCell gives a cell its own first-per-key list and reply count, and compare to fill them.
	newCell := func(body func(compare func(record ErrorRecord, context probeContext, ctx ReplyContext))) comparisonCell {
		return func() ([]comparisonFinding, int) {
			var findings []comparisonFinding
			seen := map[string]bool{}
			replies := 0
			body(func(record ErrorRecord, context probeContext, ctx ReplyContext) {
				replies++
				withRows := RESTReadOnTop(ClassifyInOrderIn(policy, scope, record, ctx), record, ctx)
				familyOnly := RESTReadOnTop(ClassifyInOrderIn(nil, scope, record, ctx), record, ctx)
				if verdictKey(withRows) == verdictKey(familyOnly) {
					return
				}
				decidedBy := "the router"
				if withRows.Row != nil {
					decidedBy = "spec row " + withRows.Row.ID
				}
				key := strings.Join([]string{apiInterface, decidedBy, verdictKey(withRows), verdictKey(familyOnly)}, "|")
				if seen[key] {
					return
				}
				seen[key] = true
				findings = append(findings, comparisonFinding{key: key, line: fmt.Sprintf(
					"%s: %s gives %s where the %s family gives %s (for example %s, reply %s)",
					apiInterface, decidedBy, verdictKey(withRows), family, verdictKey(familyOnly), context, describeRecord(record))})
			})
			return findings, replies
		}
	}
	var cells []comparisonCell
	for _, context := range contexts {
		ctx := ReplyContext{Method: context.method, IsWrite: context.isWrite, RESTRead: IsRESTReadMethod(apiInterface, context.method, context.isWrite)}
		for _, code := range codes {
			cells = append(cells, newCell(func(compare func(ErrorRecord, probeContext, ReplyContext)) {
				for _, text := range texts {
					compare(probeRecord(apiInterface, code, text, context), context, ctx)
				}
				for _, encoded := range details {
					record := probeRecord(apiInterface, code, "family check probe", context)
					record.Detail = encoded
					compare(record, context, ctx)
				}
			}))
		}
		if apiInterface == spectypes.APIInterfaceGraphQL {
			paths := rowPaths(policy.Rows)
			cells = append(cells, newCell(func(compare func(ErrorRecord, probeContext, ReplyContext)) {
				for _, path := range paths {
					record := probeRecord(apiInterface, nil, "family check probe", context)
					record.Path = path
					compare(record, context, ctx)
				}
			}))
		}
	}
	if !slices.Contains(SpecRowFamilies, family) {
		return cells
	}

	// Every family row: where it decides a reply on main, a spec row decides it too.
	for position, mapping := range chainErrorMappings[family] {
		if RouterOwnedFamilyRow(family, mapping) {
			continue
		}
		code, mappingTexts, _, ok := mappingInputs(t, mapping)
		if !ok {
			line := fmt.Sprintf("%s: the check can't build a reply for the %s family's row %d (%T): teach mappingInputs its shape", apiInterface, family, position, mapping.Matcher)
			cells = append(cells, func() ([]comparisonFinding, int) { return []comparisonFinding{{key: line, line: line}}, 0 })
			continue
		}
		if code != nil && !reaches {
			continue // ClassifyRecord reads a REST or gRPC status as the code there
		}
		var recordCode any
		if code != nil {
			recordCode = json.Number(strconv.Itoa(*code))
		}
		var probeTexts []string
		for _, text := range mappingTexts {
			probeTexts = append(probeTexts, textVariants(text)...)
		}
		if len(probeTexts) == 0 {
			probeTexts = []string{"family check probe"}
		}
		cells = append(cells, func() ([]comparisonFinding, int) {
			var findings []comparisonFinding
			replies := 0
			for _, context := range contexts {
				ctx := ReplyContext{Method: context.method, IsWrite: context.isWrite, RESTRead: IsRESTReadMethod(apiInterface, context.method, context.isWrite)}
				for _, text := range probeTexts {
					record := probeRecord(apiInterface, recordCode, text, context)
					replies++
					if _, rowCode, rowMessage := routerRowInputs(record); !mapping.Matcher.Matches(rowCode, rowMessage) {
						continue // a variant this family row doesn't read (an anchored row and text before it)
					}
					familyOnly := RESTReadOnTop(ClassifyInOrderIn(nil, scope, record, ctx), record, ctx)
					if familyOnly.Classified() != mapping.RouterError {
						continue // an earlier row decides this reply on main; not this family row's
					}
					withRows := RESTReadOnTop(ClassifyInOrderIn(policy, scope, record, ctx), record, ctx)
					if findings == nil && (withRows.Stage != StageSpecRow || withRows.TookIt != familyOnly.TookIt) {
						findings = []comparisonFinding{{
							key: fmt.Sprintf("%s|family row %d", apiInterface, position),
							line: fmt.Sprintf("%s: the %s family's row %d (%s) has no spec row (for example %s, reply %s)",
								apiInterface, family, position, mapping.RouterError.Name, context, describeRecord(record)),
						}}
					}
				}
			}
			return findings, replies
		})
	}
	return cells
}

// familyStatusContexts are the REST contexts a family's status-bound rows need (Aptos's rows read
// only under an unlisted 5xx such as 507), on reads and writes.
func familyStatusContexts(t *testing.T, family ChainFamily) []probeContext {
	t.Helper()
	var contexts []probeContext
	seen := map[int]bool{}
	for _, mapping := range chainErrorMappings[family] {
		_, _, statuses, _ := mappingInputs(t, mapping)
		for _, status := range statuses {
			if seen[status] {
				continue
			}
			seen[status] = true
			for _, isWrite := range []bool{false, true} {
				contexts = append(contexts, probeContext{method: familyCheckMethod, isWrite: isWrite, status: status})
			}
		}
	}
	return contexts
}

// rowPaths are the GraphQL paths the chain's rows read: a field a row names, and one field for a
// row that matches any path.
func rowPaths(rows []*spectypes.ErrorRow) [][]string {
	var paths [][]string
	for _, row := range rows {
		if len(row.Path) == 0 {
			continue
		}
		var path any
		if json.Unmarshal(row.Path, &path) != nil {
			continue
		}
		switch value := path.(type) {
		case string:
			paths = append(paths, []string{value})
		case bool:
			if value {
				paths = append(paths, []string{"family_check_field"})
			}
		}
	}
	return paths
}

// servedInterfaces are the interfaces of an expanded spec's enabled collections, sorted.
func servedInterfaces(spec *spectypes.Spec) []string {
	served := map[string]bool{}
	for _, collection := range spec.ApiCollections {
		if collection.Enabled {
			served[collection.CollectionData.ApiInterface] = true
		}
	}
	return slices.Sorted(maps.Keys(served))
}

// verdictName is the verdict's registry name, or the row's class when a spec row decided with a
// class of its own.
func verdictName(verdict Verdict) string {
	if verdict.RouterError == nil && verdict.Row != nil {
		return "class " + verdict.Row.Class + "/" + verdict.Row.EffectiveReason()
	}
	return verdict.Classified().Name
}

func describeRecord(record ErrorRecord) string {
	described := fmt.Sprintf("code=%v text=%q", record.Code, record.Text)
	if len(record.Detail) > 0 {
		described += fmt.Sprintf(" detail=%s", record.Detail)
	}
	if len(record.Path) > 0 {
		described += fmt.Sprintf(" path=%v", record.Path)
	}
	return described
}

// regexSamples are strings pattern matches: one per alternative, with every optional part left
// out and every repeat taken at its minimum. A sample that the pattern doesn't match, or a pattern
// with more alternatives than are sampled, fails the test rather than going unchecked.
func regexSamples(t *testing.T, pattern string) []string {
	t.Helper()
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	require.NoError(t, err, "regex %q", pattern)
	compiled := regexp.MustCompile(pattern)
	const limit = 256
	samples := sampleRegex(parsed.Simplify(), limit+1)
	require.LessOrEqual(t, len(samples), limit, "regex %q has more alternatives than the family check samples", pattern)
	for _, sample := range samples {
		require.True(t, compiled.MatchString(sample), "the family check built %q from regex %q, which it doesn't match: teach sampleRegex the construct", sample, pattern)
	}
	return samples
}

func sampleRegex(re *syntax.Regexp, limit int) []string {
	switch re.Op {
	case syntax.OpLiteral:
		return []string{string(re.Rune)}
	case syntax.OpCharClass:
		if len(re.Rune) > 0 {
			return []string{string(re.Rune[0])}
		}
		return []string{""}
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		return []string{"a"}
	case syntax.OpCapture, syntax.OpPlus:
		return sampleRegex(re.Sub[0], limit)
	case syntax.OpRepeat:
		samples := []string{""}
		for range re.Min {
			samples = crossSamples(samples, sampleRegex(re.Sub[0], limit), limit)
		}
		return samples
	case syntax.OpConcat:
		samples := []string{""}
		for _, sub := range re.Sub {
			samples = crossSamples(samples, sampleRegex(sub, limit), limit)
		}
		return samples
	case syntax.OpAlternate:
		var samples []string
		for _, sub := range re.Sub {
			samples = append(samples, sampleRegex(sub, limit)...)
		}
		if len(samples) > limit {
			samples = samples[:limit]
		}
		return samples
	default: // star, quest, anchors, word boundaries, empty: leave them out
		return []string{""}
	}
}

func crossSamples(prefixes, suffixes []string, limit int) []string {
	var samples []string
	for _, prefix := range prefixes {
		for _, suffix := range suffixes {
			samples = append(samples, prefix+suffix)
			if len(samples) == limit {
				return samples
			}
		}
	}
	return samples
}

// familyCheckMargin is how long before go test's -timeout TestLavaSpecRowsMatchTheRouterFamilies
// starts its last comparison cell, which leaves the cells already running time to end and the
// differences time to print.
const familyCheckMargin = 2 * time.Minute

// TestLavaSpecRowsMatchTheRouterFamilies holds lava-specs main to PRD §8.2's family check: every
// enabled chain's spec rows give, on every interface it serves, the verdicts its family's rows on
// main give, apart from the rows that stay in router code (routerStageRow). It fails on a lava-specs
// change that gives a chain rows its family doesn't have or takes some away, until the switch
// deletes the family tables (MAG-5607). Like TestEveryLavaSpecHasAChainFamily it reads
// LAVA_SPECS_DIR, which the lava-specs chain families workflow sets, and skips without it. It reads
// lava-specs main, not a bundled copy: the router bundles no specs yet (PRD §6, MAG-2673).
func TestLavaSpecRowsMatchTheRouterFamilies(t *testing.T) {
	dir := os.Getenv("LAVA_SPECS_DIR")
	if dir == "" {
		require.Empty(t, os.Getenv("LAVA_SPECS_REQUIRED"), "LAVA_SPECS_DIR is unset: the lava-specs chain families workflow checks lava-specs out for this test")
		t.Skip("LAVA_SPECS_DIR is unset; point it at a lava-specs checkout to check its specs")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(t, err)
	catalog := map[string]spectypes.Spec{}
	for _, file := range files {
		specs, err := speckeeper.GetAllSpecsFromFile(file)
		if err != nil {
			t.Logf("skipped, as the router skips it: %v", err)
			continue
		}
		maps.Copy(catalog, specs)
	}
	require.NotEmpty(t, catalog, "no spec found in %s", dir)

	withRows := 0
	for index := range catalog {
		if catalog[index].Errors.Readable() && len(catalog[index].Errors.Rows) > 0 {
			withRows++
		}
	}
	require.NotZero(t, withRows, "no lava-specs spec carries error rows: the family check would compare nothing")

	// A run that reaches go test's -timeout panics and prints no line, so the check starts no cell in
	// its last familyCheckMargin and prints what the cells it ran found.
	var stopAt time.Time
	if deadline, ok := t.Deadline(); ok {
		stopAt = deadline.Add(-familyCheckMargin)
	}
	found, unfinished := familyRowDifferencesBefore(t, catalog, stopAt, runtime.GOMAXPROCS(0))
	differences, stale := applyDeclaredDifferences(found, declaredDifferences)
	if unfinished > 0 {
		t.Errorf("the family check stopped %s before go test's -timeout with %d comparison cells not run. "+
			"The differences below are what the cells it ran found; a declaration may be stale only once every cell runs, so none is reported", familyCheckMargin, unfinished)
		stale = nil
	}
	if len(differences) > 0 {
		t.Errorf("%d differences between lava-specs error rows and the rows each chain's family gives it on main (PRD §8.2). "+
			"Fix the spec rows or the family table, or declare the difference in declaredDifferences with its reason (the lava-specs change that makes it):\n  %s",
			len(differences), strings.Join(differences, "\n  "))
	}
	if len(stale) > 0 {
		t.Errorf("these declared differences no longer occur; remove them from declaredDifferences:\n  %s", strings.Join(stale, "\n  "))
	}

	t.Run("row classes pending in lava-specs", func(t *testing.T) {
		for _, stale := range staleRowClassesPending(catalog, RowClassesPendingInLavaSpecs) {
			t.Errorf("every lava-specs row naming %s now gives its registered class, or none names it. Remove its entry from "+
				"RowClassesPendingInLavaSpecs (protocol/common/row_classes_pending.go), and what the entry names: %s",
				stale, RowClassesPendingInLavaSpecs[stale].Change)
		}
	})
}

// staleRowClassesPending are the entries of pending (RowClassesPendingInLavaSpecs) no error row in
// catalog still covers: none names the verdict giving the class and reason the entry says.
func staleRowClassesPending(catalog map[string]spectypes.Spec, pending map[string]RowClassPending) []string {
	covered := map[string]bool{}
	for index := range catalog {
		errors := catalog[index].Errors
		if !errors.Readable() {
			continue
		}
		for _, row := range errors.Rows {
			if row == nil || row.Answer {
				continue
			}
			if entry, ok := pending[row.Error]; ok && row.Class == entry.Class && row.Reason == entry.Reason {
				covered[row.Error] = true
			}
		}
	}
	var stale []string
	for name := range pending {
		if !covered[name] {
			stale = append(stale, name)
		}
	}
	slices.Sort(stale)
	return stale
}

// familyRowsAsSpecRows are spec rows equal to family's table on main, in its order, the
// router-stage rows left out, reading interfaces.
func familyRowsAsSpecRows(t *testing.T, family ChainFamily, interfaces ...string) []*spectypes.ErrorRow {
	t.Helper()
	var rows []*spectypes.ErrorRow
	for position, mapping := range chainErrorMappings[family] {
		if RouterOwnedFamilyRow(family, mapping) {
			continue
		}
		row := &spectypes.ErrorRow{
			ID:        fmt.Sprintf("%s.row_%d", strings.ToLower(family.String()), position),
			Interface: spectypes.InterfaceList(interfaces),
			Error:     mapping.RouterError.Name,
		}
		switch matcher := mapping.Matcher.(type) {
		case codeEqualsMatcher:
			row.Code = json.RawMessage(strconv.Itoa(matcher.code))
		case codeAndMessageMatcher:
			row.Code, row.Contains = json.RawMessage(strconv.Itoa(matcher.code)), matcher.substring
		case codeAndMessageRegexMatcher:
			row.Code, row.Regex = json.RawMessage(strconv.Itoa(matcher.code)), matcher.re.String()
		case messageContainsMatcher:
			row.Contains = matcher.substring
		case messageRegexMatcher:
			row.Regex = matcher.re.String()
		default:
			t.Fatalf("the %s table has a %T row: build it here", family, mapping.Matcher)
		}
		rows = append(rows, row)
	}
	require.NotEmpty(t, rows)
	return rows
}

// familyCheckSpec is an enabled spec serving interfaces (jsonrpc when none), with rows (nil for no
// section).
func familyCheckSpec(index string, imports []string, rows []*spectypes.ErrorRow, interfaces ...string) spectypes.Spec {
	if len(interfaces) == 0 {
		interfaces = []string{spectypes.APIInterfaceJsonRPC}
	}
	spec := spectypes.Spec{Index: index, Name: index, Enabled: true, Imports: imports}
	for _, apiInterface := range interfaces {
		spec.ApiCollections = append(spec.ApiCollections, &spectypes.ApiCollection{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: apiInterface, Type: "POST"},
		})
	}
	if rows != nil {
		spec.Errors = &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}
	}
	return spec
}

func familyCheckRow(id string, code int, errorName string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(strconv.Itoa(code)), Error: errorName,
	}
}

func requireDifferenceContaining(t *testing.T, differences []string, parts ...string) {
	t.Helper()
	for _, difference := range differences {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(difference, part)
		}
		if all {
			return
		}
	}
	t.Fatalf("no difference contains %q among:\n  %s", parts, strings.Join(differences, "\n  "))
}

// The check's own cases, on catalogs built here, so the required unit tests prove it can fail
// without a lava-specs checkout. The roots are the real indexes, so each takes its family from
// rootChainFamilies.

func TestFamilyCheck_PassesWhenEachRootCarriesItsFamilyTable(t *testing.T) {
	roots := map[ChainFamily]string{
		ChainFamilyStarknet: "STRK", ChainFamilyBitcoin: "BTC", ChainFamilySolana: "SOLANA",
		ChainFamilyNEAR: "NEAR", ChainFamilyXRP: "XRP",
	}
	for family, root := range roots {
		catalog := map[string]spectypes.Spec{
			root:            familyCheckSpec(root, nil, familyRowsAsSpecRows(t, family, spectypes.APIInterfaceJsonRPC)),
			root + "CHILDX": familyCheckSpec(root+"CHILDX", []string{root}, nil),
		}
		assert.Empty(t, familyRowDifferences(t, catalog), "%s", family)
	}
}

func TestFamilyCheck_ARowTakenAwayFailsOnEveryChainThatInheritsIt(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	catalog := map[string]spectypes.Spec{
		"STRK":  familyCheckSpec("STRK", nil, rows[1:]),
		"STRKS": familyCheckSpec("STRKS", []string{"STRK"}, nil),
	}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "STRK jsonrpc: the Starknet family's row 0", "has no spec row")
	requireDifferenceContaining(t, differences, "STRKS jsonrpc: the Starknet family's row 0", "has no spec row")
}

func TestFamilyCheck_ARowWithAnotherVerdictFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	changed := *rows[0]
	changed.Error = RouterErrorChainTxNotFound.Name
	if rows[0].Error == changed.Error {
		changed.Error = RouterErrorChainBlockNotFound.Name
	}
	rows[0] = &changed
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
	requireDifferenceContaining(t, differences, "STRK jsonrpc: spec row "+changed.ID+" gives "+changed.Error)
}

// Chains that read the same rows share one comparison, and a chain with a row of its own is compared
// on its own: STRKB's replaced row is its difference alone, and STRKC, after it, reads STRK's rows.
func TestFamilyCheck_AChildsOwnRowIsComparedOnTheChildAlone(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	changed := *rows[0]
	changed.Error = RouterErrorChainTxNotFound.Name
	if rows[0].Error == changed.Error {
		changed.Error = RouterErrorChainBlockNotFound.Name
	}
	catalog := map[string]spectypes.Spec{
		"STRK":  familyCheckSpec("STRK", nil, rows),
		"STRKA": familyCheckSpec("STRKA", []string{"STRK"}, nil),
		"STRKB": familyCheckSpec("STRKB", []string{"STRK"}, []*spectypes.ErrorRow{&changed}),
		"STRKC": familyCheckSpec("STRKC", []string{"STRK"}, nil),
	}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "STRKB jsonrpc: spec row "+changed.ID+" gives "+changed.Error)
	for _, difference := range differences {
		assert.True(t, strings.HasPrefix(difference, "STRKB jsonrpc: "), difference)
	}
}

// Narrowing every row so it reads only reads, only one status or only one method leaves the family
// rows deciding the rest on main: each fails.
func TestFamilyCheck_ANarrowedRowFails(t *testing.T) {
	cases := []struct {
		missing string
		narrow  func(*spectypes.ErrorRow)
	}{
		{"write " + familyCheckMethod, func(row *spectypes.ErrorRow) { row.Scope = spectypes.ErrorRowScopeRead }},
		{"status 500", func(row *spectypes.ErrorRow) { row.Status = json.RawMessage("200") }},
		{"read " + familyCheckMethod, func(row *spectypes.ErrorRow) { row.Methods = []string{"starknet_call"} }},
	}
	for _, tc := range cases {
		rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
		for _, row := range rows {
			tc.narrow(row)
		}
		differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
		requireDifferenceContaining(t, differences, "STRK jsonrpc: the Starknet family's row 0", "has no spec row", tc.missing)
	}
}

// Moving a phrase row ahead of the code rows changes the verdict of a reply carrying both:
// bitcoind's -26 with "txn-mempool-conflict" is the family's CHAIN_BITCOIN_VERIFY_REJECTED.
func TestFamilyCheck_AReorderedRowFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyBitcoin, spectypes.APIInterfaceJsonRPC)
	last := rows[len(rows)-1]
	require.Equal(t, "txn-mempool-conflict", last.Contains)
	reordered := append([]*spectypes.ErrorRow{last}, rows[:len(rows)-1]...)
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"BTC": familyCheckSpec("BTC", nil, reordered)})
	requireDifferenceContaining(t, differences, "BTC jsonrpc: spec row "+last.ID+" gives CHAIN_DOUBLE_SPEND", "CHAIN_BITCOIN_VERIFY_REJECTED", "code=-26")
}

// A code row on REST reads a code only where a shape puts one on the record.
func TestFamilyCheck_ARestCodeRowIsComparedWhereAShapePutsTheCodeOnTheRecord(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest)
	spec := familyCheckSpec("STRK", nil, rows, spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest)
	assert.Empty(t, familyRowDifferences(t, map[string]spectypes.Spec{"STRK": spec}), "without a shape no code reaches a REST record, so the rows are inert there")

	spec.Errors.Shapes = []*spectypes.ErrorShape{{ID: "starknet.rest_code", Interface: spectypes.APIInterfaceRest, Code: "/code"}}
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": spec})
	requireDifferenceContaining(t, differences, "STRK rest: spec row starknet.row_")
}

func TestFamilyCheck_AnAnswerRowFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	present := true
	rows = append(rows, &spectypes.ErrorRow{
		ID: "starknet.not_found_answer", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Answer: true, Methods: []string{"starknet_getBlockWithTxs"}, At: "/result", Present: &present,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound,
	})
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
	requireDifferenceContaining(t, differences, "STRK: answer row starknet.not_found_answer")
}

// A chain of another family that inherits a family's rows through a second import gains verdicts
// its own family doesn't give: CANTO's case, which "inherit": false closes.
func TestFamilyCheck_RowsReachingAChainOfAnotherFamilyFailUntilItStopsInheriting(t *testing.T) {
	gainer := familyCheckSpec("EVMSTARK", []string{"ETH1", "STRK"}, nil)
	catalog := map[string]spectypes.Spec{
		"ETH1":     familyCheckSpec("ETH1", nil, nil),
		"STRK":     familyCheckSpec("STRK", nil, familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)),
		"EVMSTARK": gainer,
	}
	differences := familyRowDifferences(t, catalog)
	require.NotEmpty(t, differences)
	for _, difference := range differences {
		assert.True(t, strings.HasPrefix(difference, "EVMSTARK jsonrpc: spec row starknet.row_"), difference)
		assert.Contains(t, difference, "where the EVM family gives")
	}

	off := false
	gainer.Errors = &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Inherit: &off}
	catalog["EVMSTARK"] = gainer
	assert.Empty(t, familyRowDifferences(t, catalog))
}

// A Cosmos SDK chain whose spec enables eth_sendRawTransaction reads the EVM node software's rows on
// main (ChainScopeOf), as EVMOS does. Its spec row in geth's words gives the verdict main gives it,
// so the check compares it in that scope and finds no difference. Without eth_sendRawTransaction,
// main reads the same reply with the Cosmos SDK family's rows alone, and the row is a difference.
func TestFamilyCheck_AChainThatServesEVMJSONRPCIsComparedWithTheEVMRowsMainGivesIt(t *testing.T) {
	nonceTooLow := &spectypes.ErrorRow{
		ID: "geth.nonce_too_low", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage("-32000"), Contains: "nonce too low", Error: RouterErrorChainNonceTooLow.Name,
	}
	catalog := func(servesEVMJSONRPC bool) map[string]spectypes.Spec {
		// The geth row reads after the family's rows, where the router's EVM rows read on main.
		rows := append(familyRowsAsSpecRows(t, ChainFamilyCosmosSDK, spectypes.APIInterfaceJsonRPC), nonceTooLow)
		spec := familyCheckSpec("ETHERMINT", nil, rows)
		spec.ApiCollections[0].Apis = []*spectypes.Api{{Name: "eth_sendRawTransaction", Enabled: servesEVMJSONRPC, Category: spectypes.SpecCategory{Stateful: 1}}}
		return map[string]spectypes.Spec{"ETHERMINT": spec}
	}

	assert.Empty(t, familyRowDifferences(t, catalog(true)))

	differences := familyRowDifferences(t, catalog(false))
	require.NotEmpty(t, differences)
	for _, difference := range differences {
		assert.True(t, strings.HasPrefix(difference, "ETHERMINT jsonrpc: spec row geth.nonce_too_low gives CHAIN_NONCE_TOO_LOW where the CosmosSDK family gives "), difference)
	}
}

// The Cosmos refusal rows are a router stage ahead of the spec rows (MAG-5606): a refused broadcast
// whose log carries a family phrase keeps the refusal's verdict, so the four phrase rows alone
// match the family.
func TestFamilyCheck_TheCosmosRefusalRowsRunAheadOfTheSpecRows(t *testing.T) {
	interfaces := []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceTendermintRPC}
	rows := familyRowsAsSpecRows(t, ChainFamilyCosmosSDK, interfaces...)
	require.Len(t, rows, len(chainErrorMappings[ChainFamilyCosmosSDK])-len(cosmosTxRefusalRows))
	catalog := map[string]spectypes.Spec{
		"COSMOSSDK":  familyCheckSpec("COSMOSSDK", []string{"TENDERMINT"}, rows, interfaces...),
		"TENDERMINT": familyCheckSpec("TENDERMINT", nil, nil, spectypes.APIInterfaceTendermintRPC),
	}
	tendermint := catalog["TENDERMINT"]
	tendermint.Enabled = false // one of the five disabled Cosmos roots, as in lava-specs
	catalog["TENDERMINT"] = tendermint
	assert.Empty(t, familyRowDifferences(t, catalog))

	refused := ErrorRecord{Interface: spectypes.APIInterfaceRest, Status: 400, Text: "cosmos tx refused: code 5, codespace bank: insufficient fee"}
	// A spec row that would read the checker's text never sees it: the stage decides first.
	greedy := &spectypes.ErrorRow{
		ID: "cosmossdk.greedy", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
		Contains: "cosmos tx refused", Error: "CHAIN_COSMOS_GREEDY", Class: spectypes.ErrorClassC5, Source: "s",
	}
	policy := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: append([]*spectypes.ErrorRow{greedy}, rows...)}
	verdict := ClassifyInOrder(policy, ChainFamilyCosmosSDK, refused, ReplyContext{})
	assert.Equal(t, StageCosmosRefusal, verdict.Stage)
	assert.Equal(t, ClassifyInOrder(nil, ChainFamilyCosmosSDK, refused, ReplyContext{}).Classified(), verdict.Classified(),
		"the stage gives the verdict the family table, which opens with the same rows, gives a chain without spec rows")
}

func TestFamilyCheck_ADisabledSpecIsNotChecked(t *testing.T) {
	strk := familyCheckSpec("STRK", nil, familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)[1:])
	strk.Enabled = false
	assert.Empty(t, familyRowDifferences(t, map[string]spectypes.Spec{"STRK": strk}))
}

func TestFamilyCheck_DeclaresExactlyTheRouterStageRows(t *testing.T) {
	declared := map[ChainFamily]int{}
	for family, mappings := range chainErrorMappings {
		for _, mapping := range mappings {
			if RouterOwnedFamilyRow(family, mapping) {
				declared[family]++
			}
		}
	}
	assert.Equal(t, map[ChainFamily]int{ChainFamilyCosmosSDK: len(cosmosTxRefusalRows), ChainFamilyXRP: 1}, declared)
	assert.Len(t, cosmosTxRefusalRows, 10)
}

// PRD §2.5's order: the child's new rows first, then the parents' rows in the parents' order, a
// replaced row in the parent row's place, a disabled one dropped, a diamond's rows once.
func TestEffectivePolicy_FollowsTheInheritanceOrder(t *testing.T) {
	a, b, c := familyCheckRow("x.a", 1, "A"), familyCheckRow("x.b", 2, "B"), familyCheckRow("x.c", 3, "C")
	b2, d := familyCheckRow("x.b", 22, "B2"), familyCheckRow("x.d", 4, "D")
	off := &spectypes.ErrorRow{ID: "x.c", Disabled: true}
	catalog := map[string]spectypes.Spec{
		"ROOT":  familyCheckSpec("ROOT", nil, []*spectypes.ErrorRow{a, b, c}),
		"MID":   familyCheckSpec("MID", []string{"ROOT"}, nil),
		"CHILD": familyCheckSpec("CHILD", []string{"ROOT", "MID"}, []*spectypes.ErrorRow{b2, d, off}),
	}
	ids := func(policy effectivePolicy) []string {
		require.Empty(t, policy.graphErrors)
		out := make([]string, 0, len(policy.rows))
		for _, row := range policy.rows {
			out = append(out, fmt.Sprintf("%s:%s", row.ID, row.Error))
		}
		return out
	}
	assert.Equal(t, []string{"x.d:D", "x.a:A", "x.b:B2"}, ids(resolveEffectivePolicy("CHILD", catalog)))
	assert.Equal(t, []string{"x.a:A", "x.b:B", "x.c:C"}, ids(resolveEffectivePolicy("MID", catalog)))

	inherit := false
	catalog["CHILD"].Errors.Inherit = &inherit
	assert.Equal(t, []string{"x.b:B2", "x.d:D"}, ids(resolveEffectivePolicy("CHILD", catalog)))
}

// A section the router can't read puts its chain and every chain importing it on the router's own
// rules (§2.1, §5.6), and the check compares neither.
func TestEffectivePolicy_AnUnreadableSectionFallsBackWithItsImporters(t *testing.T) {
	parent := familyCheckSpec("PARENT", nil, nil)
	parent.Errors = &spectypes.ErrorsSection{}
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 2, "rows": [{"id": "p.x"}]}`), parent.Errors))
	require.False(t, parent.Errors.Readable())
	catalog := map[string]spectypes.Spec{
		"PARENT": parent,
		"CHILD":  familyCheckSpec("CHILD", []string{"PARENT"}, []*spectypes.ErrorRow{familyCheckRow("c.y", 1, "Y")}),
	}
	for _, index := range []string{"PARENT", "CHILD"} {
		policy := resolveEffectivePolicy(index, catalog)
		assert.Contains(t, policy.fallback, "PARENT's errors section can't be read", index)
		assert.Empty(t, policy.rows, index)
	}
}

func TestEffectivePolicy_ReportsTheGraphErrors(t *testing.T) {
	left := familyCheckSpec("LEFT", nil, []*spectypes.ErrorRow{familyCheckRow("x.shared", 1, "ONE")})
	right := familyCheckSpec("RIGHT", nil, []*spectypes.ErrorRow{familyCheckRow("x.shared", 2, "TWO")})
	child := familyCheckSpec("CHILD", []string{"LEFT", "RIGHT"}, []*spectypes.ErrorRow{{ID: "x.nothing", Disabled: true}})
	policy := resolveEffectivePolicy("CHILD", map[string]spectypes.Spec{"LEFT": left, "RIGHT": right, "CHILD": child})
	assert.Contains(t, policy.graphErrors, "CHILD: two parents define row x.shared differently; replace or disable it")
	assert.Contains(t, policy.graphErrors, "CHILD: disables row x.nothing, which no parent gives")

	differences := familyRowDifferences(t, map[string]spectypes.Spec{"LEFT": left, "RIGHT": right, "CHILD": child})
	requireDifferenceContaining(t, differences, "CHILD: PRD §2.5 graph error: CHILD: two parents define row x.shared differently")
}

func TestRegexSamplesMatchTheirPattern(t *testing.T) {
	for _, pattern := range []string{`^(?:HTTP \d+: )?tooBusy`, `te[fmlr][A-Z][A-Z0-9_]*`, `(?i)ledger (not found|unknown)`, `^a{2,3}b+$`} {
		for _, sample := range regexSamples(t, pattern) {
			assert.Regexp(t, pattern, sample)
		}
	}
}

// Every family table on main, the ones keyed by interface included, is compared against spec rows or
// listed as not yet moved there, so a table added later can't go unchecked without a line here
// saying so.
func TestFamilyCheck_EveryFamilyTableIsComparedOrDeclared(t *testing.T) {
	for family := range chainErrorMappings {
		compared, declared := slices.Contains(SpecRowFamilies, family), slices.Contains(familiesNotYetInSpecs, family)
		assert.True(t, compared != declared,
			"the %s family table: list it in SpecRowFamilies (its rows are in lava-specs) or familiesNotYetInSpecs (not yet), not both", family)
	}
	for _, family := range familiesNotYetInSpecs {
		assert.NotEmpty(t, chainErrorMappings[family], "%s is listed as not yet in lava-specs but has no family table on main", family)
	}
	// The check compares no list keyed by interface yet, so each one on main is declared.
	for family, lists := range chainInterfaceErrorMappings {
		for transport, rows := range lists {
			if len(rows) > 0 {
				assert.NotEmpty(t, interfaceTablesNotYetInSpecs[family][transport],
					"the %s family's %s table (chainInterfaceErrorMappings) is compared nowhere: say what it holds in interfaceTablesNotYetInSpecs, or have familyRowDifferences compare it", family, transport)
			}
		}
	}
	for family, lists := range interfaceTablesNotYetInSpecs {
		for transport := range lists {
			assert.NotEmpty(t, chainInterfaceErrorMappings[family][transport],
				"the %s family's %s table is declared in interfaceTablesNotYetInSpecs, but main has no such list", family, transport)
		}
	}
}

// A chain of a family whose table is not yet in lava-specs is still compared where a spec gives it
// rows, and the family's status-bound rows (Aptos reads its errors under an unlisted 5xx) don't
// stop the check.
func TestFamilyCheck_ARowOfANotYetMigratedFamilyIsComparedWithoutCrashing(t *testing.T) {
	row := &spectypes.ErrorRow{
		ID: "aptos.mempool_full", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
		Contains: "mempool_is_full", Error: RouterErrorChainTxNotFound.Name,
	}
	catalog := map[string]spectypes.Spec{"APT1": familyCheckSpec("APT1", nil, []*spectypes.ErrorRow{row}, spectypes.APIInterfaceRest)}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "APT1 rest: spec row aptos.mempool_full gives CHAIN_TX_NOT_FOUND")
	requireDifferenceContaining(t, differences, "where the Aptos family gives CHAIN_MEMPOOL_FULL", "status 507")
}

// A row anchored at the end of the message misses the replies that carry detail after the code,
// which the family's row reads: XRPL writes "tefPAST_SEQ: <detail>".
func TestFamilyCheck_AnAnchoredRegexThatMissesRealTextFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyXRP, spectypes.APIInterfaceJsonRPC)
	require.True(t, strings.HasSuffix(rows[0].Regex, `(?:tefPAST_SEQ)\b`), rows[0].Regex)
	rows[0].Regex = strings.TrimSuffix(rows[0].Regex, `\b`) + `$`
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"XRP": familyCheckSpec("XRP", nil, rows)})
	requireDifferenceContaining(t, differences, "XRP jsonrpc: the XRP family's row 0 (CHAIN_NONCE_TOO_LOW) has no spec row", "tefPAST_SEQ: family check detail")
}

// Step 1 moves the family tables as they are: none of them gives a write verdict.
func TestFamilyCheck_AWriteVerdictFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilySolana, spectypes.APIInterfaceJsonRPC)
	var simulation *spectypes.ErrorRow
	for _, row := range rows {
		if string(row.Code) == "-32002" {
			simulation = row
		}
	}
	require.NotNil(t, simulation)
	simulation.Write = spectypes.ErrorWriteTookIt
	spec := familyCheckSpec("SOLANA", nil, rows)
	spec.Errors.WriteRows = []string{spectypes.APIInterfaceJsonRPC}
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"SOLANA": spec})
	requireDifferenceContaining(t, differences, "SOLANA: row "+simulation.ID+" gives a write verdict (took_it)")
	requireDifferenceContaining(t, differences, "SOLANA: sets write_rows [jsonrpc]")
}

// A root whose section the router can't read puts it and every chain importing it on the router's
// own rules, with none of their rows compared: the check fails rather than pass on what it skipped.
func TestFamilyCheck_AnUnreadableRootSectionFails(t *testing.T) {
	strk := familyCheckSpec("STRK", nil, nil)
	strk.Errors = &spectypes.ErrorsSection{}
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 1, "rows": "not a list"}`), strk.Errors))
	require.False(t, strk.Errors.Readable())
	catalog := map[string]spectypes.Spec{"STRK": strk, "STRKS": familyCheckSpec("STRKS", []string{"STRK"}, nil)}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "STRK: runs on the router's own rules", "STRK's errors section can't be read")
	requireDifferenceContaining(t, differences, "STRKS: runs on the router's own rules", "STRK's errors section can't be read")
}

// A row that reads the error's detail is compared on replies whose detail carries its text.
func TestFamilyCheck_ADetailRowFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilySolana, spectypes.APIInterfaceJsonRPC)
	detail := &spectypes.ErrorRow{
		ID: "solana.slots_behind", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Field: spectypes.ErrorRowFieldDetail, Contains: "numSlotsBehind", Error: RouterErrorChainStatePruned.Name,
	}
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"SOLANA": familyCheckSpec("SOLANA", nil, append([]*spectypes.ErrorRow{detail}, rows...))})
	requireDifferenceContaining(t, differences, "SOLANA jsonrpc: spec row solana.slots_behind gives CHAIN_STATE_PRUNED", "numSlotsBehind")
}

// Two phrase rows swapped change the verdict of a message carrying both: Cosmos's "insufficient
// fee" is read before "account not found".
func TestFamilyCheck_APhraseReorderFails(t *testing.T) {
	interfaces := []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceTendermintRPC}
	rows := familyRowsAsSpecRows(t, ChainFamilyCosmosSDK, interfaces...)
	last := rows[len(rows)-1]
	require.Equal(t, "account not found", last.Contains)
	reordered := append([]*spectypes.ErrorRow{last}, rows[:len(rows)-1]...)
	tendermint := familyCheckSpec("TENDERMINT", nil, nil, spectypes.APIInterfaceTendermintRPC)
	tendermint.Enabled = false
	catalog := map[string]spectypes.Spec{
		"COSMOSSDK":  familyCheckSpec("COSMOSSDK", []string{"TENDERMINT"}, reordered, interfaces...),
		"TENDERMINT": tendermint,
	}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "COSMOSSDK rest: spec row "+last.ID+" gives CHAIN_ACCOUNT_NOT_FOUND where the CosmosSDK family gives CHAIN_INSUFFICIENT_FEE",
		`text="account not found: insufficient fee`)
}

func TestFamilyCheck_ADeclaredDifferenceIsSkippedAndAStaleOneFails(t *testing.T) {
	remaining, stale := applyDeclaredDifferences(
		[]string{"NAMTSE jsonrpc: spec row x gives A", "STRKS jsonrpc: the Starknet family's row 0"},
		map[string]string{"NAMTSE jsonrpc:": "Appendix B row 3", "CANTO jsonrpc:": "closed at Step 1"},
	)
	assert.Equal(t, []string{"STRKS jsonrpc: the Starknet family's row 0"}, remaining)
	assert.Equal(t, []string{"CANTO jsonrpc:"}, stale)
	for prefix, reason := range declaredDifferences {
		assert.NotEmpty(t, reason, "declared difference %q needs its reason", prefix)
	}
}

// A cell's result keeps its place whichever cell ends first: cell 0 ends only after cell 1 has run.
func TestFamilyCheck_CellsReturnInTheirOrderWhateverEndsFirst(t *testing.T) {
	secondRan := make(chan struct{})
	cells := []comparisonCell{
		func() ([]comparisonFinding, int) {
			<-secondRan
			return []comparisonFinding{{key: "k", line: "first"}}, 1
		},
		func() ([]comparisonFinding, int) {
			close(secondRan)
			return []comparisonFinding{{key: "k", line: "second"}}, 2
		},
	}
	results := runComparisonCells(cells, time.Time{}, 2)
	require.Len(t, results, 2)
	assert.Equal(t, comparisonCellResult{findings: []comparisonFinding{{key: "k", line: "first"}}, replies: 1, ran: true}, results[0])
	assert.Equal(t, comparisonCellResult{findings: []comparisonFinding{{key: "k", line: "second"}}, replies: 2, ran: true}, results[1])
}

// A limit already passed starts no cell: the check says how many it left and prints no line a cell
// would have found, where without a limit the same catalog prints the row's difference.
func TestFamilyCheck_ATimeLimitStartsNoCellAndCountsThoseItLeft(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	catalog := map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows[1:])}

	differences, unfinished := familyRowDifferencesBefore(t, catalog, time.Time{}, 4)
	require.Zero(t, unfinished)
	requireDifferenceContaining(t, differences, "STRK jsonrpc: the Starknet family's row 0", "has no spec row")

	differences, unfinished = familyRowDifferencesBefore(t, catalog, time.Now().Add(-time.Second), 4)
	assert.Positive(t, unfinished)
	assert.Empty(t, differences)
}

// The lines, and the reply each names as its example, are the same on one goroutine and on many:
// SOLANA with every row given another verdict differs on many replies, under every context, so each
// line's example is its first reply, the first context's, whichever cell ends first.
func TestFamilyCheck_OneWorkerAndManyGiveTheSameLines(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilySolana, spectypes.APIInterfaceJsonRPC)
	require.Greater(t, len(rows), 2)
	changed := make([]*spectypes.ErrorRow, 0, len(rows))
	for _, row := range rows {
		moved := *row
		moved.Error = RouterErrorChainTxNotFound.Name
		if row.Error == moved.Error {
			moved.Error = RouterErrorChainBlockNotFound.Name
		}
		changed = append(changed, &moved)
	}
	catalog := map[string]spectypes.Spec{
		"SOLANA":  familyCheckSpec("SOLANA", nil, changed),
		"SOLANAT": familyCheckSpec("SOLANAT", []string{"SOLANA"}, rows[:1]),
	}
	serial, unfinished := familyRowDifferencesBefore(t, catalog, time.Time{}, 1)
	require.Zero(t, unfinished)
	require.Greater(t, len(serial), 4, "the catalog must differ on many lines for the order to show")
	for _, line := range serial {
		if strings.HasPrefix(line, "SOLANA jsonrpc: spec row") {
			assert.Contains(t, line, "(for example read family_check_probe, status 200,", "each line names the first reply that showed it")
		}
	}
	for range 5 {
		parallel, unfinished := familyRowDifferencesBefore(t, catalog, time.Time{}, 16)
		require.Zero(t, unfinished)
		require.Equal(t, serial, parallel)
	}
}
