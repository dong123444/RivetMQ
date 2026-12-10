package metalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"

	"github.com/dong123444/RivetMQ/internal/meta"
)

const frameVersionV5 = 5

// frozenNodeAttributesV5 固定目录节点属性在v5中的字段集合。
type frozenNodeAttributesV5 struct {
	NodeUID      meta.NodeUID
	NodeRevision uint64
	Roles        meta.NodeRole
	FaultDomain  string
}

// frozenEnableControlCatalogV5 固定目录启用输入在v5中的字段集合。
type frozenEnableControlCatalogV5 struct {
	ExpectedFeatureRevision uint64
	Attributes              []frozenNodeAttributesV5
}

// frozenCommandV5 只编码R1b新增的目录启用命令。
type frozenCommandV5 struct {
	Kind                 meta.CommandKind
	ClusterUID           meta.ClusterUID
	MetaGroupUID         meta.MetaGroupUID
	Admin                *meta.AdminContext
	EnableControlCatalog *frozenEnableControlCatalogV5
}

type wireFrameV5 struct {
	Scope        Scope           `json:"Scope"`
	Origin       Origin          `json:"Origin"`
	InitialPeers []uint64        `json:"InitialPeers"`
	Command      frozenCommandV5 `json:"Command"`
}

func v5Command(kind meta.CommandKind) bool {
	return kind == meta.CmdEnableControlCatalog
}

func freezeV5(command meta.Command) frozenCommandV5 {
	var input *frozenEnableControlCatalogV5
	if command.EnableControlCatalog != nil {
		attributes := make([]frozenNodeAttributesV5, len(command.EnableControlCatalog.Attributes))
		for i, attribute := range command.EnableControlCatalog.Attributes {
			attributes[i] = frozenNodeAttributesV5{
				NodeUID: attribute.NodeUID, NodeRevision: attribute.NodeRevision,
				Roles: attribute.Roles, FaultDomain: attribute.FaultDomain,
			}
		}
		input = &frozenEnableControlCatalogV5{
			ExpectedFeatureRevision: command.EnableControlCatalog.ExpectedFeatureRevision,
			Attributes:              attributes,
		}
	}
	return frozenCommandV5{
		Kind: command.Kind, ClusterUID: command.ClusterUID, MetaGroupUID: command.MetaGroupUID,
		Admin: command.Admin, EnableControlCatalog: input,
	}
}

func (c frozenCommandV5) command() meta.Command {
	var input *meta.EnableControlCatalogInput
	if c.EnableControlCatalog != nil {
		attributes := make([]meta.NodeAttributes, len(c.EnableControlCatalog.Attributes))
		for i, attribute := range c.EnableControlCatalog.Attributes {
			attributes[i] = meta.NodeAttributes{
				NodeUID: attribute.NodeUID, NodeRevision: attribute.NodeRevision,
				Roles: attribute.Roles, FaultDomain: attribute.FaultDomain,
			}
		}
		input = &meta.EnableControlCatalogInput{
			ExpectedFeatureRevision: c.EnableControlCatalog.ExpectedFeatureRevision,
			Attributes:              attributes,
		}
	}
	return meta.Command{
		Kind: c.Kind, ClusterUID: c.ClusterUID, MetaGroupUID: c.MetaGroupUID,
		Admin: c.Admin, EnableControlCatalog: input,
	}
}

// preflightV5AttributeCount 在结构化解码并分配属性切片前限制目录数组长度。
func preflightV5AttributeCount(payload []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') {
		return nil
	}
	return scanV5Object(decoder, "Command", func(token json.Token) error {
		if token != json.Delim('{') {
			return nil
		}
		return scanV5Object(decoder, "EnableControlCatalog", func(token json.Token) error {
			if token != json.Delim('{') {
				return nil
			}
			return scanV5Object(decoder, "Attributes", func(token json.Token) error {
				if token != json.Delim('[') {
					return nil
				}
				count := 0
				for {
					value, err := decoder.Token()
					if err != nil {
						return err
					}
					if value == json.Delim(']') {
						return nil
					}
					count++
					if count > 1024 {
						return errors.New("MetaRaft目录属性数超过上限")
					}
					if err := skipV5Value(decoder, value); err != nil {
						return err
					}
				}
			})
		})
	})
}

func scanV5Object(decoder *json.Decoder, field string, visit func(json.Token) error) error {
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := keyToken.(string)
		if !ok {
			return errors.New("MetaRaft v5 JSON对象键无效")
		}
		value, err := decoder.Token()
		if err != nil {
			return err
		}
		// 该比较需与 encoding/json 的结构体字段折叠规则一致，避免大小写或Unicode简单折叠绕过预扫描。
		if strings.EqualFold(key, field) {
			if err := visit(value); err != nil {
				return err
			}
		} else if err := skipV5Value(decoder, value); err != nil {
			return err
		}
	}
	_, err := decoder.Token()
	return err
}

func skipV5Value(decoder *json.Decoder, first json.Token) error {
	stack := make([]json.Delim, 0, 8)
	if delimiter, ok := first.(json.Delim); ok {
		if delimiter == '{' {
			stack = append(stack, '}')
		} else if delimiter == '[' {
			stack = append(stack, ']')
		}
	}
	for len(stack) > 0 {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delimiter, ok := token.(json.Delim)
		if !ok {
			continue
		}
		switch delimiter {
		case '{':
			stack = append(stack, '}')
		case '[':
			stack = append(stack, ']')
		case '}', ']':
			if stack[len(stack)-1] != delimiter {
				return errors.New("MetaRaft v5 JSON嵌套无效")
			}
			stack = stack[:len(stack)-1]
		}
	}
	return nil
}
