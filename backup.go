package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/pflag"
)

// backupRefusedFlags change what a dump contains, so a restore from it
// would lack resources or fields.
var backupRefusedFlags = []string{"ignore-config", "ignore-config-use-common", "skip-owned", "read-yaml-from", "file-name", "dir"}

// applyBackupPreset sets the options of --backup: a dump to restore from.
// It includes the Secrets (encrypted, checked after the sealing setup) and
// fails if a resource type could not be listed. Filters that only select
// what to dump (--namespaces, --kind, --exclude-namespaces, ...) are
// allowed.
func applyBackupPreset(cmd interface{ Flags() *pflag.FlagSet }, opts *options) error {
	if !opts.backup {
		return nil
	}

	flags := cmd.Flags()

	var refused []string

	for _, name := range backupRefusedFlags {
		if flags.Changed(name) {
			refused = append(refused, "--"+name)
		}
	}

	if len(refused) > 0 {
		return fmt.Errorf("--backup: %s would drop resources or fields a restore needs", strings.Join(refused, ", "))
	}

	if flags.Changed("dump-secrets") && !opts.dumpSecrets {
		return errors.New("--backup includes the Secrets, it contradicts --dump-secrets=false")
	}

	if flags.Changed("strict") && !opts.strict {
		return errors.New("--backup fails on resource types that could not be listed, it contradicts --strict=false (use --allow-unlisted for known gaps)")
	}

	opts.dumpSecrets = true
	opts.strict = true

	return nil
}
