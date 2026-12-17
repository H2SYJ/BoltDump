package app

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"github.com/H2SYJ/BoltDump/internal/clickhouse"
	"github.com/H2SYJ/BoltDump/internal/model"
	"slices"
	"strings"
)

type Profile struct {
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Remember   bool              `json:"remember"`
	Sealed     []byte            `json:"sealed,omitempty"`
	Connection clickhouse.Config `json:"connection"`
}
type profileCommand struct {
	Action, ID, Name string
	Remember         bool
	Connection       clickhouse.Config
}

func sameTarget(a, b clickhouse.Config) bool {
	return a.URL == b.URL && a.Username == b.Username && a.TLS == b.TLS && a.Verify == b.Verify
}

func (c Config) profile(id string) (Profile, bool) {
	for _, p := range c.Profiles {
		if p.ID == id {
			return p, true
		}
	}
	return Profile{}, false
}
func (c Config) sanitized(public bool) Config {
	c.Profiles = slices.Clone(c.Profiles)
	c.ClickHouse.Password = ""
	for i := range c.Profiles {
		c.Profiles[i].Connection.Password = ""
		if public {
			c.Profiles[i].Sealed = nil
		}
	}
	if public {
		resolved := model.ResolveVerify(c.Verify)
		c.Verify = &resolved
	} else if c.Verify != nil {
		v := *c.Verify
		c.Verify = &v
	}
	return c
}
func (a *App) initProfiles() error {
	c := a.cfg
	if len(c.Profiles) == 0 {
		conn, e := clickhouse.Normalize(c.ClickHouse)
		if e != nil {
			return e
		}
		if conn.Username == "" {
			conn.Username = "default"
		}
		if conn.Database == "" {
			conn.Database = "default"
		}
		c.Active = "legacy"
		c.Profiles = []Profile{{ID: c.Active, Name: "默认连接", Connection: conn}}
	}
	for i, p := range c.Profiles {
		if p.Remember && len(p.Sealed) > 0 {
			raw, e := protect(p.Sealed, true)
			if e != nil {
				return errors.New("Windows 无法解密已保存的密码")
			}
			c.Profiles[i].Connection.Password = string(raw)
		}
	}
	p, ok := c.profile(c.Active)
	if !ok {
		return errors.New("当前连接不存在")
	}
	c.ClickHouse = p.Connection
	for i := range c.Schedules {
		if c.Schedules[i].Backup.ProfileID == "" {
			c.Schedules[i].Backup.ProfileID = c.Active
		}
	}
	return a.save(c)
}
func (a *App) changeProfile(c Config, cmd profileCommand) (Config, error) {
	c.Profiles = slices.Clone(c.Profiles)
	i := slices.IndexFunc(c.Profiles, func(p Profile) bool { return p.ID == cmd.ID })
	used := slices.ContainsFunc(c.Schedules, func(s model.Schedule) bool { return s.Backup.ProfileID == cmd.ID })
	switch cmd.Action {
	case "select":
		if i < 0 {
			return Config{}, errors.New("连接不存在")
		}
		c.Active = cmd.ID
	case "delete":
		if i < 0 || len(c.Profiles) == 1 || used {
			return Config{}, errors.New("不能删除唯一连接或定时规则正在使用的连接")
		}
		c.Profiles = slices.Delete(c.Profiles, i, i+1)
		if c.Active == cmd.ID {
			c.Active = c.Profiles[0].ID
		}
	case "save":
		conn, e := clickhouse.Normalize(cmd.Connection)
		if e != nil {
			return Config{}, e
		}
		name := strings.TrimSpace(cmd.Name)
		if name == "" {
			return Config{}, errors.New("请输入连接名称")
		}
		for _, p := range c.Profiles {
			if p.Name == name && p.ID != cmd.ID {
				return Config{}, errors.New("连接名称已存在")
			}
		}
		if i < 0 {
			if cmd.ID != "" {
				return Config{}, errors.New("连接不存在")
			}
			var id [16]byte
			if _, e := rand.Read(id[:]); e != nil {
				return Config{}, e
			}
			cmd.ID = hex.EncodeToString(id[:])
			i = len(c.Profiles)
			c.Profiles = append(c.Profiles, Profile{})
		} else {
			old := c.Profiles[i].Connection
			same := sameTarget(conn, old)
			if used && (!same || old.Database != conn.Database) {
				return Config{}, errors.New("定时规则正在使用此连接，请新建连接")
			}
			if same && conn.Password == "" {
				conn.Password = old.Password
			}
		}
		p := Profile{ID: cmd.ID, Name: name, Connection: conn, Remember: cmd.Remember}
		if p.Remember && conn.Password != "" {
			p.Sealed, e = protect([]byte(conn.Password), false)
			if e != nil {
				return Config{}, e
			}
		}
		c.Profiles[i] = p
		c.Active = p.ID
	default:
		return Config{}, errors.New("未知连接操作")
	}
	p, _ := c.profile(c.Active)
	c.ClickHouse = p.Connection
	return c.sanitized(true), a.save(c)
}
