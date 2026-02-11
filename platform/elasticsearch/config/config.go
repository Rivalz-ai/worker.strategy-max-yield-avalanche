package config

import (
	"fmt"
	"strings"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/config/vault"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
)

func GetConfig(vault *vault.Vault, config_path string) map[string]string {
	config_path = strings.TrimSuffix(config_path, "/")
	m := utils.DictionaryString()
	m["HOST"] = vault.ReadVAR(fmt.Sprintf("%s/HOST", config_path))
	m["USERNAME"] = vault.ReadVAR(fmt.Sprintf("%s/USERNAME", config_path))
	m["PASSWORD"] = vault.ReadVAR(fmt.Sprintf("%s/PASSWORD", config_path))
	m["USE_SSL"] = vault.ReadVAR(fmt.Sprintf("%s/USE_SSL", config_path))
	m["MAX_IDLE_CONN"] = vault.ReadVAR(fmt.Sprintf("%s/MAX_IDLE_CONN", config_path))
	m["TIME_OUT"] = vault.ReadVAR(fmt.Sprintf("%s/TIME_OUT", config_path))
	m["CERT"] = vault.ReadVAR(fmt.Sprintf("%s/CERT", config_path))
	m["INDEX_PREFIX"] = vault.ReadVAR(fmt.Sprintf("%s/INDEX_PREFIX", config_path))
	m["NUM_WORKER_INSERT_MANY"] = vault.ReadVAR(fmt.Sprintf("%s/NUM_WORKER_INSERT_MANY", config_path))
	return m
}
func MergeConfig(global, local map[string]string) map[string]string {
	m := utils.DictionaryString()
	if utils.Map_contains(global, "HOST") || utils.Map_contains(local, "HOST") {
		if utils.Map_contains(local, "HOST") && local["HOST"] != "" {
			m["HOST"] = local["HOST"]
		} else {
			m["HOST"] = global["HOST"]
		}
	}
	if utils.Map_contains(global, "USERNAME") || utils.Map_contains(local, "USERNAME") {
		if utils.Map_contains(local, "USERNAME") && local["USERNAME"] != "" {
			m["USERNAME"] = local["USERNAME"]
		} else {
			m["USERNAME"] = global["USERNAME"]
		}
	}
	if utils.Map_contains(global, "PASSWORD") || utils.Map_contains(local, "PASSWORD") {
		if utils.Map_contains(local, "PASSWORD") && local["PASSWORD"] != "" {
			m["PASSWORD"] = local["PASSWORD"]
		} else {
			m["PASSWORD"] = global["PASSWORD"]
		}
	}
	if utils.Map_contains(global, "USE_SSL") || utils.Map_contains(local, "USE_SSL") {
		if utils.Map_contains(local, "USE_SSL") && local["USE_SSL"] != "" {
			m["USE_SSL"] = local["USE_SSL"]
		} else {
			m["USE_SSL"] = global["USE_SSL"]
		}
	}
	if utils.Map_contains(global, "MAX_IDLE_CONN") || utils.Map_contains(local, "MAX_IDLE_CONN") {
		if utils.Map_contains(local, "MAX_IDLE_CONN") && local["MAX_IDLE_CONN"] != "" {
			m["MAX_IDLE_CONN"] = local["USMAX_IDLE_CONNE_SSL"]
		} else {
			m["MAX_IDLE_CONN"] = global["MAX_IDLE_CONN"]
		}
	}
	if utils.Map_contains(global, "TIME_OUT") || utils.Map_contains(local, "TIME_OUT") {
		if utils.Map_contains(local, "TIME_OUT") && local["TIME_OUT"] != "" {
			m["TIME_OUT"] = local["TIME_OUT"]
		} else {
			m["TIME_OUT"] = global["TIME_OUT"]
		}
	}
	if utils.Map_contains(global, "CERT") || utils.Map_contains(local, "CERT") {
		if utils.Map_contains(local, "CERT") && local["CERT"] != "" {
			m["CERT"] = local["CERT"]
		} else {
			m["CERT"] = global["CERT"]
		}
	}
	if utils.Map_contains(global, "INDEX_PREFIX") || utils.Map_contains(local, "INDEX_PREFIX") {
		if utils.Map_contains(local, "INDEX_PREFIX") && local["INDEX_PREFIX"] != "" {
			m["INDEX_PREFIX"] = local["INDEX_PREFIX"]
		} else {
			m["INDEX_PREFIX"] = global["INDEX_PREFIX"]
		}
	}
	if utils.Map_contains(global, "NUM_WORKER_INSERT_MANY") || utils.Map_contains(local, "NUM_WORKER_INSERT_MANY") {
		if utils.Map_contains(local, "NUM_WORKER_INSERT_MANY") && local["NUM_WORKER_INSERT_MANY"] != "" {
			m["NUM_WORKER_INSERT_MANY"] = local["NUM_WORKER_INSERT_MANY"]
		} else {
			m["NUM_WORKER_INSERT_MANY"] = global["NUM_WORKER_INSERT_MANY"]
		}
	}
	return m
}
