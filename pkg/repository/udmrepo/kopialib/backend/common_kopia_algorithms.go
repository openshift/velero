package backend

import (
	"os"
	"slices"

	"github.com/kopia/kopia/repo/encryption"
	"github.com/kopia/kopia/repo/hashing"
	"github.com/kopia/kopia/repo/splitter"

	"github.com/velero-io/velero/pkg/repository/udmrepo"
)

// Downstream-only: OADP lets users override the kopia algorithms with env vars.
// Inject them into the flags map so upstream's optionalHaveStringWithDefault
// keeps owning the defaults.
func applyKopiaAlgorithmEnv(flags map[string]string) map[string]string {
	merged := make(map[string]string, len(flags)+3)
	for k, v := range flags {
		merged[k] = v
	}

	setKopiaAlgorithmFromEnv(merged, "KOPIA_HASHING_ALGORITHM", udmrepo.StoreOptionGenHashAlgo, hashing.SupportedAlgorithms())
	setKopiaAlgorithmFromEnv(merged, "KOPIA_ENCRYPTION_ALGORITHM", udmrepo.StoreOptionGenEncryptAlgo, encryption.SupportedAlgorithms(false))
	setKopiaAlgorithmFromEnv(merged, "KOPIA_SPLITTER_ALGORITHM", udmrepo.StoreOptionGenSplitAlgo, splitter.SupportedAlgorithms())

	return merged
}

func setKopiaAlgorithmFromEnv(flags map[string]string, envKey, flagKey string, supported []string) {
	value := os.Getenv(envKey)
	if value == "" || !slices.Contains(supported, value) {
		return
	}
	flags[flagKey] = value
}
