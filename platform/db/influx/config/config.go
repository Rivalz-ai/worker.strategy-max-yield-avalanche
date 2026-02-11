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
	m["SERVER_URL"] = vault.ReadVAR(fmt.Sprintf("%s/SERVER_URL", config_path))
	m["TOKEN"] = vault.ReadVAR(fmt.Sprintf("%s/TOKEN", config_path))
	m["ORG_NAME"] = vault.ReadVAR(fmt.Sprintf("%s/ORG_NAME", config_path))
	return m
}

func GetLocalConfig(vault *vault.Vault, config_path string) map[string]string {
	config_path = strings.TrimSuffix(config_path, "/")
	m := utils.DictionaryString()
	m["SERVER_URL"] = vault.ReadVAR(fmt.Sprintf("%s/SERVER_URL", config_path))
	m["TOKEN"] = vault.ReadVAR(fmt.Sprintf("%s/TOKEN", config_path))
	m["ORG_NAME"] = vault.ReadVAR(fmt.Sprintf("%s/ORG_NAME", config_path))

	if len(m["SERVER_URL"]) == 0 || len(m["TOKEN"]) == 0 || len(m["ORG_NAME"]) == 0 {
		return map[string]string{}
	}

	return m
}
