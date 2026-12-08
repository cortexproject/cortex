package ring

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// partitionTokensDigest hashes a token list as its decimal values, one per line.
func partitionTokensDigest(tokens Tokens) string {
	var sb strings.Builder
	for _, t := range tokens {
		sb.WriteString(strconv.FormatUint(uint64(t), 10))
		sb.WriteByte('\n')
	}
	sum := sha256.Sum256([]byte(sb.String()))
	return hex.EncodeToString(sum[:])
}

// partitionTokenDigests pins the output of the generator. Regenerating these
// values is a breaking change: existing partitions hold the tokens the current
// algorithm gave them, and a different algorithm would place new partitions
// without knowing where those went.
var partitionTokenDigests = map[int]string{
	0:  "3b5e7717049ceae13eb7441c64d33e415b4015f602afbe68bb10dc27208241cc",
	1:  "57dcf8e575be1d91d37af2f553acbfb2f44e0df7550497fc2d917b934f4a9a2d",
	2:  "035d5434673e7835e71fa06e215daf15be385fb1a992b0e7ecb972e994216a15",
	3:  "27317493800b4ee3f6aaa2dafdc894ecaa633f9027baf3bd5959f9a2b255cd01",
	4:  "a68556daf6cddf6fc69fa0ee768fe2dd123791bc0fd012775e082dab8f594d93",
	5:  "255a189e838bb0ce447fc5bee73a1a0c455457bd150c630784eaaffe262ae5c0",
	6:  "bf9e59b3fe44097be50ccd8d6b2e80365edff7301431f5cff04d2eb8fc54e40c",
	7:  "4c4a13bba32086096810e86aadd56b5d9bb7d45ca2d89a761809d67492b789e7",
	8:  "2d50cfe6021e726a90084ea7a7906e359af397fa71057e72b79c28284dd6d957",
	9:  "2bd2c1d5e02113493942bd54fe23f9617ce02ef1297c1313eb625ece6313314b",
	10: "a7ae029d467ae4ddb78db100b2a00c4d1f85c7dc38b607428fda50e0a37d5100",
	11: "f7d3bb988f126b1e83da17a3aa0a72ecc6e6d1158c4af6916a1cbf231fbdb1ed",
	12: "3013ced346fead494974e9f7cdb376a53e5851893dfb84194fa58617b5f07c7f",
	13: "80ecadd5521c23f95dfeb0cfeefc3d54d7bb91c9fd46a0c6d8ffd437c943de69",
	14: "4d085308ed8d1b524f46221e4142ecea5c0c22a1796cb592043b49979629939d",
	15: "4061140460b70524092cdd2b5483afba81a9bd3d3895b70361a01a8c1a053f91",
	16: "685d479224f03abdee7cdc0244c1757e5934ab9913f27a8d6489306016ad89ad",
	17: "d5142662ea14dcc9076c04e4049fc3615b1dbc8e3d1948127864a5676ad05ecb",
	18: "20eea585d8f6fe82efbe6576dd14f3bbf9a3079d7b2dda5d8967675e9a7e161c",
	19: "1c99263494ecb07968bc7fd0efda8bb0758c666d529ec976558331da8ea32eaa",
	20: "d23d7d4b97e6f17f4c2040553c4b828d4d92dd61c63e096a789a9e47cdd13151",

	// Index 1112 is the first to skip a partition whose widest range is too
	// narrow, so only indexes above it cover that path and the heap's Pop.
	1200: "14d10bf4d61dbf6503c723f873fdffe0f976564ae67f62f536bae52d43799716",
}

func TestGeneratePartitionTokens_Digests(t *testing.T) {
	for index, digest := range partitionTokenDigests {
		tokens, err := GeneratePartitionTokens(index)
		require.NoError(t, err)
		require.Len(t, tokens, partitionTokenCount)
		require.True(t, slices.IsSorted(tokens), "tokens of partition %d are not sorted", index)
		require.Equal(t, digest, partitionTokensDigest(tokens), "tokens of partition %d changed", index)
	}
}

func TestGeneratePartitionTokens_KnownValues(t *testing.T) {
	for _, tc := range []struct {
		index  int
		first  Tokens
		last   uint32
		spaced bool
	}{
		{index: 0, first: Tokens{0, 8388608, 16777216}, last: 4286578688, spaced: true},
		{index: 1, first: Tokens{4194304, 12582912, 20971520}, last: 4290772992},
	} {
		tokens, err := GeneratePartitionTokens(tc.index)
		require.NoError(t, err)
		require.Equal(t, tc.first, tokens[:len(tc.first)])
		require.Equal(t, tc.last, tokens[len(tokens)-1])

		if tc.spaced {
			// Partition 0 is evenly spaced, which every later partition subdivides.
			step := tokens[1] - tokens[0]
			for i := range tokens {
				require.Equal(t, uint32(i)*step, tokens[i])
			}
		}
	}
}

// Partition 1 takes the midpoint of each of partition 0's ranges.
func TestGeneratePartitionTokens_SecondPartitionSplitsFirst(t *testing.T) {
	first, err := GeneratePartitionTokens(0)
	require.NoError(t, err)
	second, err := GeneratePartitionTokens(1)
	require.NoError(t, err)

	step := first[1] - first[0]
	for i := range second {
		require.Equal(t, first[i]+step/2, second[i])
	}
}

func TestGeneratePartitionTokens_Deterministic(t *testing.T) {
	for _, index := range []int{0, 1, 7, 33, 64} {
		want, err := GeneratePartitionTokens(index)
		require.NoError(t, err)

		for range 3 {
			got, err := GeneratePartitionTokens(index)
			require.NoError(t, err)
			require.Equal(t, want, got, "partition %d is not deterministic", index)
		}
	}
}

func TestGeneratePartitionTokens_UniqueAcrossPartitions(t *testing.T) {
	const partitions = 64

	owner := make(map[uint32]int, partitions*partitionTokenCount)
	for index := range partitions {
		tokens, err := GeneratePartitionTokens(index)
		require.NoError(t, err)

		for _, token := range tokens {
			if other, taken := owner[token]; taken {
				t.Fatalf("token %d owned by both partition %d and partition %d", token, other, index)
			}
			owner[token] = index
		}
	}
	require.Len(t, owner, partitions*partitionTokenCount)
}

// A partition's tokens must not depend on how many partitions were generated
// alongside it, because partitions are created one at a time.
func TestGeneratePartitionTokens_IndependentOfRunLength(t *testing.T) {
	const upTo = 20

	inRun, err := partitionTokensByIndex(upTo)
	require.NoError(t, err)

	for index := 0; index <= upTo; index++ {
		alone, err := GeneratePartitionTokens(index)
		require.NoError(t, err)

		together := slices.Clone(inRun[index])
		slices.Sort(together)
		require.Equal(t, alone, together, "partition %d differs when generated alone", index)
	}
}

func TestGeneratePartitionTokens_InvalidIndex(t *testing.T) {
	for _, index := range []int{-1, -512, maxPartitionIndex + 1} {
		_, err := GeneratePartitionTokens(index)
		require.Error(t, err, "index %d should be rejected", index)
	}
}
