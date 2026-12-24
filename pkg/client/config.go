package client

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/sirupsen/logrus"
	"gopkg.in/yaml.v3"
)

// Config information of sync client
type Config struct {
	// the authentication information of each registry
	AuthList map[string]types.Auth `json:"auth" yaml:"auth"`

	// a <source_repo>:<dest_repo> map
	ImageList map[string]interface{} `json:"images" yaml:"images"`

	// only images with selected os can be sync
	osFilterList []string
	// only images with selected architecture can be sync
	archFilterList []string
}

// NewSyncConfig creates a Config struct.
func NewSyncConfig(configFile, authFilePath, imageFilePath string,
	osFilterList, archFilterList []string, disableExpandEnv bool, logger *logrus.Logger) (*Config, error) {
	if len(configFile) == 0 && len(imageFilePath) == 0 {
		return nil, fmt.Errorf("neither config.json nor images.json is provided")
	}

	if len(configFile) == 0 && len(authFilePath) == 0 && logger != nil {
		logger.Warnf("[Warning] No authentication information found because neither " +
			"config.json nor auth.json provided, image-syncer may not work fine.")
	}

	var config Config

	if len(configFile) != 0 {
		if err := openAndDecode(configFile, &config); err != nil {
			return nil, fmt.Errorf("decode config file %v failed, error %v", configFile, err)
		}
		if !disableExpandEnv {
			config.AuthList = expandEnv(config.AuthList)
		}
	} else {
		if len(authFilePath) != 0 {
			if err := openAndDecode(authFilePath, &config.AuthList); err != nil {
				return nil, fmt.Errorf("decode auth file %v error: %v", authFilePath, err)
			}
		}
		if !disableExpandEnv {
			config.AuthList = expandEnv(config.AuthList)
		}

		if err := openAndDecode(imageFilePath, &config.ImageList); err != nil {
			return nil, fmt.Errorf("decode image file %v error: %v", imageFilePath, err)
		}
	}

	config.osFilterList = osFilterList
	config.archFilterList = archFilterList

	return &config, nil
}

// Open json/yaml file and decode into target interface
func openAndDecode(filePath string, target interface{}) error {
	if !strings.HasSuffix(filePath, ".yaml") &&
		!strings.HasSuffix(filePath, ".yml") &&
		!strings.HasSuffix(filePath, ".json") {
		return fmt.Errorf("only one of yaml/yml/json format is supported")
	}

	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return fmt.Errorf("file %v not exist: %v", filePath, err)
	}

	file, err := os.OpenFile(filePath, os.O_RDONLY, 0666)
	if err != nil {
		return fmt.Errorf("open file %v error: %v", filePath, err)
	}
	defer file.Close()

	if strings.HasSuffix(filePath, ".yaml") || strings.HasSuffix(filePath, ".yml") {
		decoder := yaml.NewDecoder(file)
		if err := decoder.Decode(target); err != nil {
			return fmt.Errorf("unmarshal config error: %v", err)
		}
	} else {
		decoder := json.NewDecoder(file)
		if err := decoder.Decode(target); err != nil {
			return fmt.Errorf("unmarshal config error: %v", err)
		}
	}

	return nil
}

// GetAuth gets the authentication information in Config using longest-prefix matching.
func (c *Config) GetAuth(repository string) (types.Auth, bool) {
	auth := types.Auth{}
	prefixLen := 0
	exist := false

	for key, value := range c.AuthList {
		if matched := utils.RepoMathPrefix(repository, key); matched {
			if len(key) > prefixLen {
				prefixLen = len(key)
				auth = value
				exist = true
			}
		}
	}

	return auth, exist
}

func expandEnv(authMap map[string]types.Auth) map[string]types.Auth {
	result := make(map[string]types.Auth, len(authMap))

	for registry, auth := range authMap {
		var expandedExtra map[string]string
		if len(auth.DeleterConfig) > 0 {
			expandedExtra = make(map[string]string, len(auth.DeleterConfig))
			for k, v := range auth.DeleterConfig {
				expandedExtra[k] = os.ExpandEnv(v)
			}
		}
		result[registry] = types.Auth{
			Username:      os.ExpandEnv(auth.Username),
			Password:      os.ExpandEnv(auth.Password),
			Insecure:      auth.Insecure,
			Deleter:       os.ExpandEnv(auth.Deleter),
			DeleterConfig: expandedExtra,
		}
	}

	return result
}
